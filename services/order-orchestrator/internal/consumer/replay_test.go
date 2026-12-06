package consumer_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/consumer"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/dlqtool"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

// Task 28: DLQ replay end to end. A record fails permanently and is dead-lettered; the cause is
// removed; the replay (scripts/dlq.ps1 replay -> dlqtool.Replay) is applied exactly once, and a
// second replay of the same DLQ record is a no-op (inbox). An envelope problem is refused.
func TestDLQReplayIsAppliedExactlyOnceAfterTheCauseIsRemoved(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	a := newPendingOrder(t, p, st)
	x := uuid.NewString()
	cleanupEvents(t, p, x)

	last := k.send(a, reserved(x, a))
	poison := k.send(uuid.NewString(), []byte(`{"not": json`))
	first := startConsumerWith(t, k, st, func(c *consumer.Config) {
		c.PermanentMaxAttempts = 3
		c.PermanentRetryInitial = 50 * time.Millisecond
		c.FailEvent = func(id string) error {
			if id == x {
				return errors.New("handler bug (test), fixed later")
			}
			return nil
		}
	})
	waitFor(t, "both records dead-lettered and committed", 30*time.Second, func() bool { return k.committed() == poison+1 })
	_ = last
	first.shutdown()
	if s, _ := status(t, p, a); s != "PENDING" {
		t.Fatalf("dead-lettered record changed the order: %s", s)
	}

	// the cause is removed: the consumer runs without the failing hook
	rec := newRecording(st)
	startConsumerWith(t, k, rec, func(*consumer.Config) {})

	tool, err := dlqtool.New(brokers())
	if err != nil {
		t.Fatal(err)
	}
	defer tool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	waitFor(t, "two DLQ records", 30*time.Second, func() bool {
		all, _ := tool.All(ctx, k.dlq)
		return len(all) == 2
	})
	all, err := tool.All(ctx, k.dlq)
	if err != nil {
		t.Fatal(err)
	}
	var handler, envelope *dlqtool.Record
	for i := range all {
		switch all[i].Headers["x-dlq-reason"] {
		case "HANDLER_FAILED":
			handler = &all[i]
		case "NOT_JSON":
			envelope = &all[i]
		}
	}
	if handler == nil || envelope == nil {
		t.Fatalf("DLQ records: %+v", all)
	}
	if _, err := tool.Replay(ctx, envelope, false); !errors.Is(err, dlqtool.ErrRefused) {
		t.Fatalf("replay of a NOT_JSON record without -force: err = %v, want refused", err)
	}

	landed, err := tool.Replay(ctx, handler, false)
	if err != nil {
		t.Fatal(err)
	}
	if landed.Topic != k.topic || landed.Partition != 0 {
		t.Fatalf("replayed to %s/%d, want %s/0 (x-original-partition)", landed.Topic, landed.Partition, k.topic)
	}
	waitFor(t, "replay applied", 30*time.Second, func() bool { return slices.Contains(rec.results(x), store.EventApplied) })
	if s, _ := status(t, p, a); s != "STOCK_RESERVED" {
		t.Fatalf("after replay: %s", s)
	}

	// a second replay of the same DLQ record: the inbox drops it
	if _, err := tool.Replay(ctx, handler, false); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "second replay consumed", 30*time.Second, func() bool { return len(rec.results(x)) == 2 })
	if got := rec.results(x); got[0] != store.EventApplied || got[1] != store.EventDuplicate {
		t.Fatalf("results %v, want applied then duplicate (applied exactly once)", got)
	}
	var history int
	if err := p.QueryRow(ctx, `SELECT count(*) FROM order_history WHERE order_id = $1 AND to_status = 'STOCK_RESERVED'`, a).Scan(&history); err != nil {
		t.Fatal(err)
	}
	if history != 1 {
		t.Fatalf("%d STOCK_RESERVED history rows, want 1", history)
	}

	un, err := tool.Unreplayed(ctx, k.dlq)
	if err != nil {
		t.Fatal(err)
	}
	if len(un) != 1 || un[0].Headers["x-dlq-reason"] != "NOT_JSON" {
		t.Fatalf("unreplayed = %+v, want only the NOT_JSON record", un)
	}
}
