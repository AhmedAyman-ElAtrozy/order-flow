// Package relay publishes outbox rows to Kafka (rule 7):
//
//   - exactly one active leader, elected with pg_try_advisory_lock on a
//     dedicated connection;
//   - rows in seq order, one at a time, with a synchronous send;
//   - published_at is set only after the broker acknowledged the record.
//
// Guarantee: at-least-once, in order per orderId. A crash between the ack
// and the UPDATE republishes that row on the next run; consumers deduplicate
// by eventId (rule 3). Nothing is ever skipped: on a send error the relay
// retries the same row before touching any later one.
package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/jackc/pgx/v5"
)

// DefaultLockKey is the advisory lock id shared by every Orchestrator
// instance. Only the holder publishes.
const DefaultLockKey int64 = 7_351_662_140_021

// Publisher sends one record and returns only after the broker acked it (or
// with an error).
type Publisher interface {
	Publish(ctx context.Context, topic string, key, value []byte) error
}

// Config tunes the relay.
type Config struct {
	LockKey      int64         // advisory lock id (default DefaultLockKey)
	BatchSize    int           // rows read per query (default 100)
	PollInterval time.Duration // idle wait when nothing is pending (default 250ms)
	RetryBackoff time.Duration // wait after a send or DB error (default 1s)

	// AfterPublish, if set, runs after a record is acked and BEFORE it is
	// marked published: the exact point where a crash causes a duplicate.
	// Tests use it to simulate that crash; nil in production.
	AfterPublish func(seq int64, eventID string) error
}

func (c Config) withDefaults() Config {
	if c.LockKey == 0 {
		c.LockKey = DefaultLockKey
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 100
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 250 * time.Millisecond
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = time.Second
	}
	return c
}

// Relay is one relay instance. Start one per process; leader election makes
// running several safe.
type Relay struct {
	connCfg *pgx.ConnConfig
	pub     Publisher
	cfg     Config
	log     *slog.Logger

	leader    atomic.Bool
	published atomic.Int64
}

// New returns a relay that opens its own connection from connCfg (it must
// not come from a pool: the advisory lock belongs to that one session).
func New(connCfg *pgx.ConnConfig, pub Publisher, cfg Config, log *slog.Logger) *Relay {
	return &Relay{connCfg: connCfg, pub: pub, cfg: cfg.withDefaults(), log: log.With("component", "outbox-relay")}
}

// IsLeader reports whether this instance currently holds the lock.
func (r *Relay) IsLeader() bool { return r.leader.Load() }

// Published is how many records this instance has published and marked.
func (r *Relay) Published() int64 { return r.published.Load() }

var errNotLeader = errors.New("another relay holds the lock")

// Run blocks until ctx is cancelled. Followers retry the lock every few
// poll intervals; a leader that loses its connection steps down and retries.
func (r *Relay) Run(ctx context.Context) error {
	for {
		err := r.lead(ctx)
		if ctx.Err() != nil {
			return nil
		}
		wait := r.cfg.PollInterval * 4
		if !errors.Is(err, errNotLeader) {
			r.log.WarnContext(ctx, "relay stepped down", "err", err)
			wait = r.cfg.RetryBackoff
		}
		if !sleep(ctx, wait) {
			return nil
		}
	}
}

// lead connects, tries the lock, and publishes for as long as it holds it.
// Every outbox query runs on the lock's own connection: if that session
// dies, the lock is gone AND the next query fails, so a relay can never keep
// publishing after losing leadership without noticing.
func (r *Relay) lead(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, r.connCfg.Copy())
	if err != nil {
		return fmt.Errorf("relay connect: %w", err)
	}
	// Closing the session releases the advisory lock.
	defer conn.Close(context.Background())

	var got bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, r.cfg.LockKey).Scan(&got); err != nil {
		return fmt.Errorf("relay lock: %w", err)
	}
	if !got {
		return errNotLeader
	}
	r.leader.Store(true)
	metrics.RelayLeader.Set(1)
	defer func() { r.leader.Store(false); metrics.RelayLeader.Set(0) }()
	r.log.InfoContext(ctx, "relay is leader", "lockKey", r.cfg.LockKey)

	for {
		n, err := r.publishBatch(ctx, conn)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var pe *publishError
		switch {
		case errors.As(err, &pe):
			metrics.RelayPublishErrors.Inc()
			// Kafka trouble: keep the lock, retry the SAME row after a pause.
			r.log.WarnContext(ctx, "publish failed, will retry the same row",
				"seq", pe.seq, "eventId", pe.eventID, "orderId", pe.orderID, "err", pe.err)
			if !sleep(ctx, r.cfg.RetryBackoff) {
				return ctx.Err()
			}
		case err != nil:
			return err // DB trouble: step down, the session (and lock) may be gone
		case n == 0:
			if !sleep(ctx, r.cfg.PollInterval) {
				return ctx.Err()
			}
		}
	}
}

type row struct {
	seq     int64
	eventID string
	topic   string
	key     string
	payload string
}

type publishError struct {
	seq              int64
	eventID, orderID string
	err              error
}

func (e *publishError) Error() string { return fmt.Sprintf("publish seq %d: %v", e.seq, e.err) }
func (e *publishError) Unwrap() error { return e.err }

// publishBatch publishes the oldest unpublished rows in seq order and
// returns how many were published and marked.
func (r *Relay) publishBatch(ctx context.Context, conn *pgx.Conn) (int, error) {
	rows, err := conn.Query(ctx, `
		SELECT seq, event_id::text, topic, msg_key, payload::text
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY seq
		LIMIT $1`, r.cfg.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("read outbox: %w", err)
	}
	batch, err := pgx.CollectRows(rows, func(cr pgx.CollectableRow) (row, error) {
		var x row
		err := cr.Scan(&x.seq, &x.eventID, &x.topic, &x.key, &x.payload)
		return x, err
	})
	if err != nil {
		return 0, fmt.Errorf("read outbox: %w", err)
	}

	done := 0
	for _, x := range batch {
		// Synchronous: the next row is not sent until this one is acked, so
		// the broker sees each order's events in seq order (rule 7).
		if err := r.pub.Publish(ctx, x.topic, []byte(x.key), []byte(x.payload)); err != nil {
			return done, &publishError{seq: x.seq, eventID: x.eventID, orderID: x.key, err: err}
		}
		if r.cfg.AfterPublish != nil {
			if err := r.cfg.AfterPublish(x.seq, x.eventID); err != nil {
				return done, fmt.Errorf("after publish hook: %w", err)
			}
		}
		// Marked only after the ack. "AND published_at IS NULL" keeps the
		// first timestamp if a row is ever published twice.
		if _, err := conn.Exec(ctx,
			`UPDATE outbox SET published_at = now() WHERE seq = $1 AND published_at IS NULL`, x.seq); err != nil {
			return done, fmt.Errorf("mark seq %d published: %w", x.seq, err)
		}
		r.published.Add(1)
		done++
		r.log.DebugContext(ctx, "event published", "seq", x.seq, "eventId", x.eventID, "orderId", x.key, "topic", x.topic)
	}
	return done, nil
}

// sleep waits d or until ctx is done; it reports whether ctx is still live.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
