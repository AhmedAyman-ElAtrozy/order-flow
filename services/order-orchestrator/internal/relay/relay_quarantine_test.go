package relay_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/relay"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

// poisoned wraps the real publisher: every send of the events in `fail` fails while failing is
// on; Ping fails while brokerDown is on. Everything else goes to Kafka.
type poisoned struct {
	relay.Publisher
	mu         sync.Mutex
	fail       map[string]bool
	failing    atomic.Bool
	brokerDown atomic.Bool
	sends      atomic.Int32
}

func (p *poisoned) Publish(ctx context.Context, topic string, key, value []byte) error {
	var env struct {
		EventID string `json:"eventId"`
	}
	_ = json.Unmarshal(value, &env)
	p.mu.Lock()
	bad := p.fail[env.EventID]
	p.mu.Unlock()
	if bad && p.failing.Load() {
		p.sends.Add(1)
		return errors.New("MESSAGE_TOO_LARGE (test: this row can never be sent)")
	}
	return p.Publisher.Publish(ctx, topic, key, value)
}

func (p *poisoned) Ping(ctx context.Context) error {
	if p.brokerDown.Load() {
		return errors.New("test: no broker answers")
	}
	return p.Publisher.Ping(ctx)
}

type rowState struct {
	failures    int
	quarantined bool
	published   *time.Time
}

func state(t *testing.T, pool *pgxpool.Pool, eventID string) rowState {
	t.Helper()
	var s rowState
	if err := pool.QueryRow(context.Background(),
		`SELECT failure_count, quarantined_at IS NOT NULL, published_at FROM outbox WHERE event_id = $1`, eventID).
		Scan(&s.failures, &s.quarantined, &s.published); err != nil {
		t.Fatal(err)
	}
	return s
}

// release is what scripts/outbox.ps1 release <seq> runs.
func release(t *testing.T, pool *pgxpool.Pool, eventID string) {
	t.Helper()
	tag, err := pool.Exec(context.Background(), `
		UPDATE outbox SET quarantined_at = NULL, failure_count = 0
		 WHERE event_id = $1 AND quarantined_at IS NOT NULL AND published_at IS NULL`, eventID)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("release: %v (%d rows)", err, tag.RowsAffected())
	}
}

func waitUntil(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Task 28: a row that always fails is quarantined after QuarantineAfter counted failures; other
// orders keep flowing; the same order's later row is held back; releasing resumes in order.
func TestPoisonRowIsQuarantinedOtherOrdersFlowAndReleaseResumesInOrder(t *testing.T) {
	pool := storetest.Pool(t)
	a := newOrders(t, pool, 1, 1) // OrderCreated, OrderCancelled
	b := newOrders(t, pool, 1, 0) // another order, created after
	var aIDs, bIDs []string
	for _, v := range a {
		aIDs = v
	}
	for _, v := range b {
		bIDs = v
	}
	a1, a2, b1 := aIDs[0], aIDs[1], bIDs[0]
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `UPDATE outbox SET quarantined_at = NULL WHERE event_id = ANY($1)`, []string{a1, a2, b1})
	})

	pub := &poisoned{Publisher: publisher(t), fail: map[string]bool{a1: true}}
	pub.failing.Store(true)
	start(t, pool, pub, relay.Config{LockKey: lockKey(), QuarantineAfter: 3})

	waitUntil(t, "A's first row quarantined", 30*time.Second, func() bool { return state(t, pool, a1).quarantined })
	if s := state(t, pool, a1); s.failures != 3 || s.published != nil {
		t.Fatalf("quarantined row: %+v, want failure_count 3 and unpublished", s)
	}
	waitPublished(t, pool, []string{b1}, 20*time.Second) // another order keeps flowing
	time.Sleep(time.Second)                              // several relay passes
	if s := state(t, pool, a2); s.published != nil || s.quarantined {
		t.Fatalf("A's later row must be held back (unpublished, not quarantined itself): %+v", s)
	}
	if n := pub.sends.Load(); n != 3 {
		t.Fatalf("the quarantined row was sent %d times, want 3 (never again until released)", n)
	}

	pub.failing.Store(false) // the cause is fixed
	release(t, pool, a1)
	waitPublished(t, pool, []string{a1, a2}, 20*time.Second)
	s1, s2 := state(t, pool, a1), state(t, pool, a2)
	if s2.published.Before(*s1.published) {
		t.Fatalf("after release A's rows went out of order: %v then %v", s1.published, s2.published)
	}
}

// Task 28: during a broker outage every send fails, but no row is at fault: nothing is counted,
// nothing is quarantined, and the head row is retried until the broker is back.
func TestFailuresWhileNoBrokerAnswersAreNotCountedTowardQuarantine(t *testing.T) {
	pool := storetest.Pool(t)
	a := newOrders(t, pool, 1, 0)
	var a1 string
	for _, v := range a {
		a1 = v[0]
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `UPDATE outbox SET quarantined_at = NULL WHERE event_id = $1`, a1)
	})
	pub := &poisoned{Publisher: publisher(t), fail: map[string]bool{a1: true}}
	pub.failing.Store(true)
	pub.brokerDown.Store(true)
	start(t, pool, pub, relay.Config{LockKey: lockKey(), QuarantineAfter: 2})

	waitUntil(t, "6 failed sends", 30*time.Second, func() bool { return pub.sends.Load() >= 6 })
	if s := state(t, pool, a1); s.failures != 0 || s.quarantined {
		t.Fatalf("an outage counted against the row: %+v", s)
	}
	pub.brokerDown.Store(false)
	pub.failing.Store(false)
	waitPublished(t, pool, []string{a1}, 20*time.Second)
}
