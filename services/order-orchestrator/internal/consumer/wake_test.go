package consumer_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/consumer"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

// Task 30 (ADR-049): AfterReserved (the payment initiator's wake-up) fires once per order that
// the consumer actually moved to STOCK_RESERVED, after the commit; never for a duplicate, a
// rejection or a stale result.
func TestAfterReservedFiresOnlyForAnAppliedReservation(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	a, b := newPendingOrder(t, p, st), newPendingOrder(t, p, st)
	ea, dup, eb, stale := uuid.NewString(), "", uuid.NewString(), uuid.NewString()
	dup = ea
	cleanupEvents(t, p, ea, eb, stale)

	var fired atomic.Int32
	k.send(a, reserved(ea, a))                 // applied: PENDING -> STOCK_RESERVED (fires)
	k.send(a, reserved(dup, a))                // the same event again: duplicate (no)
	k.send(b, rejected(eb, b, "OUT_OF_STOCK")) // rejected (no)
	last := k.send(a, reserved(stale, a))      // a new event for an order already reserved: stale (no)
	startConsumerWith(t, k, st, func(c *consumer.Config) {
		c.AfterReserved = func() {
			if s, _ := status(t, p, a); s != "STOCK_RESERVED" {
				t.Errorf("woken before the commit was visible: order is %s", s)
			}
			fired.Add(1)
		}
	})
	waitFor(t, "all four consumed", 30*time.Second, func() bool { return k.committed() == last+1 })
	if n := fired.Load(); n != 1 {
		t.Fatalf("AfterReserved fired %d times, want 1", n)
	}
}
