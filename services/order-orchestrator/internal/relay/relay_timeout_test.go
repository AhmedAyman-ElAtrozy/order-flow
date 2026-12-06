package relay_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/relay"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

// timingOut wraps the real publisher: the first `fails` sends of one event fail the way
// KafkaPublisher.Publish fails when its per-send deadline fires (context.DeadlineExceeded,
// see TestPublishFailsWithinItsTimeoutWhenNoBrokerAnswers); every other send goes to Kafka.
type timingOut struct {
	relay.Publisher
	eventID string
	fails   int

	mu       sync.Mutex
	attempts int // sends of eventID
}

func (p *timingOut) Publish(ctx context.Context, topic string, key, value []byte) error {
	var env struct {
		EventID string `json:"eventId"`
	}
	_ = json.Unmarshal(value, &env)
	if env.EventID == p.eventID {
		p.mu.Lock()
		p.attempts++
		n := p.attempts
		p.mu.Unlock()
		if n <= p.fails {
			return fmt.Errorf("produce to %s: %w", topic, context.DeadlineExceeded)
		}
	}
	return p.Publisher.Publish(ctx, topic, key, value)
}

func (p *timingOut) count() int { p.mu.Lock(); defer p.mu.Unlock(); return p.attempts }

// TestTimedOutSendLeavesTheRowUnpublishedAndRetriesIt: a send that times out is neither
// skipped nor marked. The row keeps published_at NULL, the row behind it (same order) waits,
// and the relay sends the SAME row again on its next pass until the broker acks it.
func TestTimedOutSendLeavesTheRowUnpublishedAndRetriesIt(t *testing.T) {
	pool := storetest.Pool(t)
	byOrder := newOrders(t, pool, 1, 1) // OrderCreated then OrderCancelled
	var ids []string
	for _, v := range byOrder {
		ids = v
	}
	created, cancelled := ids[0], ids[1]
	pub := &timingOut{Publisher: publisher(t), eventID: created, fails: 3}

	r := start(t, pool, pub, relay.Config{LockKey: lockKey()})

	// while the sends of `created` keep timing out (RetryBackoff is 200 ms in tests)
	deadline := time.Now().Add(20 * time.Second)
	for pub.count() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("relay made %d sends of the row in 20s", pub.count())
		}
		time.Sleep(20 * time.Millisecond)
	}
	var createdPending, cancelledPending bool
	pool.QueryRow(context.Background(), `SELECT published_at IS NULL FROM outbox WHERE event_id = $1`, created).Scan(&createdPending)
	pool.QueryRow(context.Background(), `SELECT published_at IS NULL FROM outbox WHERE event_id = $1`, cancelled).Scan(&cancelledPending)
	if !createdPending {
		t.Fatal("a row whose send timed out was marked published")
	}
	if !cancelledPending {
		t.Fatal("the row behind a timed-out row was published first: the relay skipped it (rule 7)")
	}

	// then the broker acks: the same row is published, and only then the one behind it
	waitPublished(t, pool, ids, 20*time.Second)
	if got := pub.count(); got != 4 {
		t.Fatalf("sends of the timed-out row = %d, want 3 timeouts + 1 success", got)
	}
	var createdAt, cancelledAt time.Time
	pool.QueryRow(context.Background(), `SELECT published_at FROM outbox WHERE event_id = $1`, created).Scan(&createdAt)
	pool.QueryRow(context.Background(), `SELECT published_at FROM outbox WHERE event_id = $1`, cancelled).Scan(&cancelledAt)
	if cancelledAt.Before(createdAt) {
		t.Fatalf("OrderCancelled marked at %v before OrderCreated at %v", cancelledAt, createdAt)
	}
	if r.r.Published() < 2 {
		t.Fatalf("relay counted %d published", r.r.Published())
	}
}
