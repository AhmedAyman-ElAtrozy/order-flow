package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/saga"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/twmb/franz-go/pkg/kgo"
)

// EventStore is what the consumer needs from the store.
type EventStore interface {
	ProcessEvent(ctx context.Context, eventID, orderID string, decide store.Decide, cause store.Cause) (store.EventResult, order.Outcome, error)
}

// ErrSimulatedCrash, returned by the AfterDBCommit test hook, makes Run stop
// immediately WITHOUT committing the offset, like a process killed between
// the database commit and the offset commit.
var ErrSimulatedCrash = errors.New("simulated crash between DB commit and offset commit (test hook)")

// Config for the inventory-results consumer.
type Config struct {
	Brokers      []string
	Group        string
	Topic        string
	DLQTopic     string
	RetryInitial time.Duration // transient: first back-off (attempts unlimited)
	RetryMax     time.Duration // back-off cap, both kinds

	// PermanentMaxAttempts: a record whose handler fails with a PERMANENT error (see Transient)
	// is tried this many times, then sent to the DLQ and committed (default 5).
	PermanentMaxAttempts int
	// PermanentRetryInitial: first back-off between those attempts, doubling (default 500ms).
	PermanentRetryInitial time.Duration

	// FailEvent is a TEST-ONLY hook: a non-nil error for an eventId makes that record fail
	// permanently before the store is called. nil in production; main sets it only from a binary
	// built with -tags testhooks (ORCHESTRATOR_TEST_FAIL_EVENT_IDS).
	FailEvent func(eventID string) error

	// AfterReserved (optional) runs after an InventoryReserved was APPLIED and committed, i.e. the
	// order is now STOCK_RESERVED: main uses it to wake the payment initiator (Task 30, ADR-049).
	// It must not block.
	AfterReserved func()

	// AfterDBCommit is a TEST-ONLY hook, called after the store committed and
	// BEFORE the offset commit. It is nil in production: main sets it only
	// from a binary built with -tags testhooks (testhook_on.go).
	AfterDBCommit func(eventID string) error
}

// Consumer reads orderflow.inventory.v1 in one goroutine. Records are handled
// strictly one after another, and the next record is never touched until the
// current one has succeeded, so per-partition order holds and nothing is
// skipped.
type Consumer struct {
	cl    *kgo.Client
	store EventStore
	cfg   Config
	log   *slog.Logger
}

// New creates the consumer-group client. auto-commit is DISABLED: offsets are
// committed by handle() only, record by record, after the DB commit.
func New(cfg Config, st EventStore, log *slog.Logger) (*Consumer, error) {
	if cfg.RetryInitial <= 0 {
		cfg.RetryInitial = 500 * time.Millisecond
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 30 * time.Second
	}
	if cfg.PermanentMaxAttempts <= 0 {
		cfg.PermanentMaxAttempts = 5
	}
	if cfg.PermanentRetryInitial <= 0 {
		cfg.PermanentRetryInitial = 500 * time.Millisecond
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("order-orchestrator-consumer"),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// No rebalance while a polled batch is being handled: a partition is
		// never taken away in the middle of a record.
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		// DLQ producing: acks=all, same key hashing as the relay.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ProducerLinger(0),
		kgo.ProduceRequestTimeout(10*time.Second),
		kgo.RecordDeliveryTimeout(30*time.Second),
		kgo.DialTimeout(5*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer client: %w", err)
	}
	return &Consumer{cl: cl, store: st, cfg: cfg, log: log.With("component", "inventory-consumer", "group", cfg.Group)}, nil
}

// Close leaves the group. It never commits: uncommitted records are read
// again by the next owner (and are no-ops thanks to the inbox).
func (c *Consumer) Close() { c.cl.Close() }

// Run polls and handles records until ctx is done (returns nil) or the test
// hook simulates a crash (returns ErrSimulatedCrash).
func (c *Consumer) Run(ctx context.Context) error {
	c.log.InfoContext(ctx, "inventory consumer started", "topic", c.cfg.Topic, "dlq", c.cfg.DLQTopic)
	for {
		fetches := c.cl.PollRecords(ctx, 100)
		if ctx.Err() != nil {
			c.cl.AllowRebalance()
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.log.WarnContext(ctx, "fetch error", "topic", topic, "partition", partition, "err", err)
		})
		var stop error
		fetches.EachRecord(func(r *kgo.Record) {
			if stop != nil {
				return
			}
			stop = c.handle(ctx, r)
		})
		c.cl.AllowRebalance()
		if stop != nil {
			if errors.Is(stop, ErrSimulatedCrash) {
				return stop
			}
			return nil // ctx cancelled
		}
	}
}

// handle processes one record until it is done, then commits its offset (docs/failure-policy.md).
//   - A TRANSIENT failure (database or Kafka unreachable, timeout, deadlock, ...) is retried with
//     exponential back-off, forever, WITHOUT committing: nothing is skipped.
//   - A PERMANENT failure is tried PermanentMaxAttempts times, then the record goes to the DLQ
//     unchanged (x-dlq-reason HANDLER_FAILED, x-dlq-attempts) and only then is committed, so the
//     records behind it on the partition keep flowing. A DLQ send that fails is transient.
func (c *Consumer) handle(ctx context.Context, r *kgo.Record) error {
	orderID, corrID := PeekIDs(r.Value)
	log := c.log.With("orderId", orderID, "correlationId", corrID, "partition", r.Partition, "offset", r.Offset)
	permanent := 0 // consecutive permanent failures of this record
	var lastErr error
	for attempt := 1; ; attempt++ {
		var err error
		if permanent >= c.cfg.PermanentMaxAttempts {
			err = c.deadLetterFailed(ctx, log, r, permanent, lastErr)
		} else {
			err = c.processOnce(ctx, log, r)
		}
		if err == nil {
			// Rule 4: the DB transaction (or the DLQ ack, or the skip) is
			// done; only now commit this record's offset, synchronously.
			if cerr := c.cl.CommitRecords(ctx, r); cerr != nil {
				// Not fatal: the record will be redelivered and is a no-op.
				log.WarnContext(ctx, "offset commit failed; the record will be redelivered and deduplicated", "err", cerr)
			}
			return nil
		}
		if errors.Is(err, ErrSimulatedCrash) {
			log.WarnContext(ctx, "TEST HOOK: stopping after the DB commit, before the offset commit")
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		metrics.KafkaRecords.WithLabelValues("retry").Inc()
		var wait time.Duration
		if permanent < c.cfg.PermanentMaxAttempts && !Transient(err) {
			permanent++
			lastErr = err
			if permanent >= c.cfg.PermanentMaxAttempts {
				continue // to the DLQ now
			}
			wait = backoff(c.cfg.PermanentRetryInitial, c.cfg.RetryMax, permanent)
			log.WarnContext(ctx, "permanent failure, will retry a bounded number of times (offset NOT committed)",
				"attempt", permanent, "maxAttempts", c.cfg.PermanentMaxAttempts, "retryIn", wait.String(), "err", err)
		} else {
			if permanent < c.cfg.PermanentMaxAttempts {
				permanent = 0 // an infrastructure error in between: the permanent count starts again
			}
			wait = backoff(c.cfg.RetryInitial, c.cfg.RetryMax, attempt)
			log.WarnContext(ctx, "transient failure, will retry (offset NOT committed)", "attempt", attempt, "retryIn", wait.String(), "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// processOnce returns nil when the record may be committed.
func (c *Consumer) processOnce(ctx context.Context, log *slog.Logger, r *kgo.Record) error {
	env, poison := Parse(r.Key, r.Value)
	if poison != nil {
		if err := c.deadLetter(ctx, r, poison, 1); err != nil {
			return err // DLQ not acknowledged: do NOT commit, retry
		}
		log.WarnContext(ctx, "poison record sent to DLQ", "reason", poison.Reason, "error", poison.Msg)
		metrics.DLQForwards.Inc()
		metrics.KafkaRecords.WithLabelValues("dlq").Inc()
		return nil
	}
	log = log.With("eventId", env.EventID, "type", env.Type)
	if !env.Known() {
		// Contract rule: skip, commit, write nothing (not even the inbox).
		log.WarnContext(ctx, "unknown event skipped", "version", env.Version)
		metrics.KafkaRecords.WithLabelValues("skipped").Inc()
		return nil
	}

	if c.cfg.FailEvent != nil {
		if err := c.cfg.FailEvent(env.EventID); err != nil {
			return err
		}
	}

	var decide store.Decide
	switch env.Type {
	case TypeInventoryReserved:
		decide = saga.OnInventoryReserved
	case TypeInventoryRejected:
		reason := env.RejectReason
		decide = func(o order.Order) (order.Outcome, error) { return saga.OnInventoryRejected(o, reason) }
	case TypeInventoryReleased:
		// CANCELLED -> CANCELLED history entry only (Task 17, contracts/events.md).
		decide = saga.OnInventoryReleased
	default:
		return fmt.Errorf("no route for known type %s", env.Type) // unreachable: Known() lists exactly these
	}

	res, out, err := c.store.ProcessEvent(ctx, env.EventID, env.OrderID, decide,
		store.Cause{CorrelationID: env.CorrelationID, CausationID: env.EventID})
	if err != nil {
		return err
	}
	metrics.KafkaRecords.WithLabelValues(recordOutcome(res)).Inc()
	switch res {
	case store.EventApplied:
		log.InfoContext(ctx, "inventory result applied", "from", out.History.From, "to", out.History.To, "reason", out.History.Reason)
		if out.History.To == order.StatusStockReserved && c.cfg.AfterReserved != nil {
			c.cfg.AfterReserved()
		}
	case store.EventIgnored:
		log.InfoContext(ctx, "late or stale inventory result ignored")
	case store.EventDuplicate:
		log.InfoContext(ctx, "duplicate event skipped (inbox)")
	case store.EventUnknownOrder:
		log.WarnContext(ctx, "inventory result for an unknown order: recorded and committed")
	}
	if c.cfg.AfterDBCommit != nil {
		if err := c.cfg.AfterDBCommit(env.EventID); err != nil {
			return err
		}
	}
	return nil
}

// deadLetterFailed sends a record whose handler failed permanently attempts times (err is the
// last failure) to the DLQ. A failed DLQ send is returned: it is retried as a transient error.
func (c *Consumer) deadLetterFailed(ctx context.Context, log *slog.Logger, r *kgo.Record, attempts int, err error) error {
	if derr := c.deadLetter(ctx, r, &Poison{Reason: ReasonHandlerFailed, Msg: errorClass(err) + ": " + err.Error()}, attempts); derr != nil {
		return derr
	}
	eventID, typ := "", ""
	if env, p := Parse(r.Key, r.Value); p == nil {
		eventID, typ = env.EventID, env.Type
	}
	log.ErrorContext(ctx, "permanent failure: record sent to the DLQ after bounded retries, offset will be committed",
		"eventId", eventID, "type", typ, "attempts", attempts, "dlq", c.cfg.DLQTopic, "err", err)
	metrics.DLQForwards.Inc()
	metrics.KafkaRecords.WithLabelValues("dlq").Inc()
	return nil
}

// errorClass is the Go type of the innermost wrapped error, for x-dlq-error ("*pgconn.PgError: ...").
func errorClass(err error) string {
	for {
		next := errors.Unwrap(err)
		if next == nil {
			return fmt.Sprintf("%T", err)
		}
		err = next
	}
}

// deadLetter produces the original key and value, unchanged, to the DLQ with
// the contract headers, and waits for the broker ack.
func (c *Consumer) deadLetter(ctx context.Context, r *kgo.Record, p *Poison, attempts int) error {
	msg := strings.Join(strings.Fields(p.Msg), " ")
	if len(msg) > 300 {
		msg = msg[:300]
	}
	rec := &kgo.Record{
		Topic: c.cfg.DLQTopic,
		Key:   r.Key,
		Value: r.Value,
		Headers: []kgo.RecordHeader{
			{Key: "x-dlq-reason", Value: []byte(p.Reason)},
			{Key: "x-dlq-error", Value: []byte(msg)},
			{Key: "x-original-topic", Value: []byte(r.Topic)},
			{Key: "x-original-partition", Value: []byte(strconv.Itoa(int(r.Partition)))},
			{Key: "x-original-offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
			{Key: "x-dlq-consumer", Value: []byte(c.cfg.Group)},
			{Key: "x-dlq-at", Value: []byte(time.Now().UTC().Format("2006-01-02T15:04:05.000Z"))},
			{Key: "x-dlq-attempts", Value: []byte(strconv.Itoa(attempts))},
		},
	}
	if err := c.cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("dlq produce: %w", err)
	}
	return nil
}

// backoff: initial, x2 per attempt, capped.
func backoff(initial, max time.Duration, attempt int) time.Duration {
	d := initial
	for i := 1; i < attempt && d < max; i++ {
		d *= 2
	}
	if d > max {
		d = max
	}
	return d
}

// recordOutcome maps a store result to the metric's outcome label: a late or stale result
// is "skipped" (nothing changed), an unknown order is "applied" (recorded and committed).
func recordOutcome(r store.EventResult) string {
	switch r {
	case store.EventDuplicate:
		return "duplicate"
	case store.EventIgnored:
		return "skipped"
	default:
		return "applied"
	}
}
