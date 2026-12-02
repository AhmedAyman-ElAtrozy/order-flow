package saga_test

import (
	"errors"
	"testing"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/saga"
)

func ord(s order.Status) order.Order {
	return order.Order{ID: "o", CustomerID: "c", Status: s}
}

// Every state x {Reserved, Rejected}: only PENDING moves.
func TestInventoryResultsOnlyMovePending(t *testing.T) {
	for _, s := range order.AllStatuses() {
		res, err := saga.OnInventoryReserved(ord(s))
		if err != nil {
			t.Fatalf("%s reserved: %v", s, err)
		}
		rej, err := saga.OnInventoryRejected(ord(s), "OUT_OF_STOCK")
		if err != nil {
			t.Fatalf("%s rejected: %v", s, err)
		}
		if s == order.StatusPending {
			if !res.Applied || res.Order.Status != order.StatusStockReserved || len(res.Effects) != 0 {
				t.Errorf("PENDING + InventoryReserved = %+v", res)
			}
			if res.History.Trigger != order.KindInventoryReserved || res.History.From != order.StatusPending {
				t.Errorf("history = %+v", res.History)
			}
			if !rej.Applied || rej.Order.Status != order.StatusRejectedOutOfStock || rej.Order.StatusReason != order.ReasonOutOfStock {
				t.Errorf("PENDING + InventoryRejected = %+v", rej)
			}
			continue
		}
		if res.Applied || rej.Applied {
			t.Errorf("%s: a late inventory result must change nothing (reserved=%v rejected=%v)", s, res.Applied, rej.Applied)
		}
	}
}

func TestEveryRejectReasonIsKept(t *testing.T) {
	for _, r := range []string{"OUT_OF_STOCK", "UNKNOWN_SKU", "INVALID_QUANTITY"} {
		out, err := saga.OnInventoryRejected(ord(order.StatusPending), r)
		if err != nil {
			t.Fatal(err)
		}
		if out.Order.StatusReason != order.StatusReason(r) || out.History.Reason != order.StatusReason(r) {
			t.Errorf("%s: reason not kept: %+v", r, out)
		}
	}
}

func TestUnknownRejectReasonIsAnError(t *testing.T) {
	_, err := saga.OnInventoryRejected(ord(order.StatusPending), "EXPIRED")
	if !errors.Is(err, order.ErrInvalidEvent) {
		t.Fatalf("err = %v", err)
	}
}
