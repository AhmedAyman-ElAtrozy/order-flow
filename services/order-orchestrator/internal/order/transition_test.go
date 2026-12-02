package order_test

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
)

// Short aliases keep the 56-row table readable.
const (
	pending   = order.StatusPending
	reserved  = order.StatusStockReserved
	rejected  = order.StatusRejectedOutOfStock
	payPend   = order.StatusPaymentPending
	payUnk    = order.StatusPaymentUnknown
	confirmed = order.StatusConfirmed
	cancelled = order.StatusCancelled
)

var (
	evReserved  = order.InventoryReserved{}
	evRejected  = order.InventoryRejected{Reason: order.ReasonOutOfStock}
	evInitiated = order.PaymentInitiated{}
	evConfirmed = order.PaymentConfirmed{}
	evFailed    = order.PaymentFailed{}
	evTimedOut  = order.PaymentTimedOut{}
	evCancel    = order.CancelRequested{Reason: order.ReasonCustomer}
	evExpiry    = order.ExpiryElapsed{}
	evReleased  = order.InventoryReleased{}
)

// orderIn builds the input order for a state. End states carry the reason
// they would really have, so "unchanged" is checked against a realistic value.
func orderIn(s order.Status) order.Order {
	o := order.Order{
		ID:         "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14",
		CustomerID: "3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01",
		Status:     s,
	}
	switch s {
	case rejected:
		o.StatusReason = order.ReasonOutOfStock
	case cancelled:
		o.StatusReason = order.ReasonCustomer
	}
	return o
}

// expect describes the Outcome a row must produce.
type expect struct {
	applied         bool
	to              order.Status
	reason          order.StatusReason
	cancelRequested bool
	exception       order.Exception
	effects         []order.Effect
	err             error
}

// ignored: Applied=false, order unchanged, no effects, no history.
var ignored = expect{applied: false}

// final: ErrOrderFinal (cancel on an end state).
var final = expect{err: order.ErrOrderFinal}

func to(s order.Status, reason order.StatusReason, effects ...order.Effect) expect {
	return expect{applied: true, to: s, reason: reason, effects: effects}
}

type row struct {
	from  order.Status
	event order.Event
	want  expect
}

// matrix is the full contract: one explicit row for every (state x event)
// pair, 7 x 9 = 63. TestMatrixIsComplete fails if a pair is missing or
// duplicated, so adding a state or an event forces a decision here.
var matrix = []row{
	// PENDING: waiting for Inventory.
	{pending, evReserved, to(reserved, "")},
	{pending, evRejected, to(rejected, order.ReasonOutOfStock)}, // no event: nothing reserved
	{pending, evInitiated, ignored},
	{pending, evConfirmed, ignored},
	{pending, evFailed, ignored},
	{pending, evTimedOut, ignored},
	{pending, evCancel, to(cancelled, order.ReasonCustomer, order.PublishOrderCancelled{Reason: order.ReasonCustomer})},
	{pending, evExpiry, to(cancelled, order.ReasonExpired, order.PublishOrderCancelled{Reason: order.ReasonExpired})},
	{pending, evReleased, ignored}, // nothing reserved yet to release

	// STOCK_RESERVED: stock held, payment not started.
	{reserved, evReserved, ignored}, // duplicate
	{reserved, evRejected, ignored}, // stale
	{reserved, evInitiated, to(payPend, "")},
	{reserved, evConfirmed, ignored},
	{reserved, evFailed, ignored},
	{reserved, evTimedOut, ignored},
	{reserved, evCancel, to(cancelled, order.ReasonCustomer, order.PublishOrderCancelled{Reason: order.ReasonCustomer})},
	{reserved, evExpiry, ignored}, // rule 14: only PENDING expires
	{reserved, evReleased, ignored},

	// REJECTED_OUT_OF_STOCK: end state.
	{rejected, evReserved, ignored},
	{rejected, evRejected, ignored},
	{rejected, evInitiated, ignored},
	{rejected, evConfirmed, ignored},
	{rejected, evFailed, ignored},
	{rejected, evTimedOut, ignored},
	{rejected, evCancel, final},
	{rejected, evExpiry, ignored},
	{rejected, evReleased, ignored}, // nothing was reserved

	// PAYMENT_PENDING: adapter called, outcome open.
	{payPend, evReserved, ignored},
	{payPend, evRejected, ignored},
	{payPend, evInitiated, ignored}, // duplicate
	{payPend, evConfirmed, to(confirmed, "", order.PublishOrderConfirmed{})},
	{payPend, evFailed, to(cancelled, order.ReasonPaymentFailed, order.PublishOrderCancelled{Reason: order.ReasonPaymentFailed})},
	{payPend, evTimedOut, to(payUnk, "")},                                          // rule 11: timeout is UNKNOWN, never FAILED
	{payPend, evCancel, expect{applied: true, to: payPend, cancelRequested: true}}, // rule 13: deferred
	{payPend, evExpiry, ignored},                                                   // rule 14: never expires
	{payPend, evReleased, ignored},

	// PAYMENT_UNKNOWN: timed out, waiting for callback or reconciliation.
	{payUnk, evReserved, ignored},
	{payUnk, evRejected, ignored},
	{payUnk, evInitiated, ignored},
	{payUnk, evConfirmed, to(confirmed, "", order.PublishOrderConfirmed{})},
	{payUnk, evFailed, to(cancelled, order.ReasonPaymentFailed, order.PublishOrderCancelled{Reason: order.ReasonPaymentFailed})},
	{payUnk, evTimedOut, ignored}, // already unknown
	{payUnk, evCancel, expect{applied: true, to: payUnk, cancelRequested: true}}, // rule 13: deferred
	{payUnk, evExpiry, ignored},
	{payUnk, evReleased, ignored},

	// CONFIRMED: end state.
	{confirmed, evReserved, ignored},
	{confirmed, evRejected, ignored},
	{confirmed, evInitiated, ignored},
	{confirmed, evConfirmed, ignored}, // duplicate callback
	{confirmed, evFailed, ignored},
	{confirmed, evTimedOut, ignored},
	{confirmed, evCancel, final},
	{confirmed, evExpiry, ignored},
	{confirmed, evReleased, ignored}, // committed, never released

	// CANCELLED: end state.
	{cancelled, evReserved, ignored}, // stale: reserve arrived after cancel
	{cancelled, evRejected, ignored},
	{cancelled, evInitiated, ignored},
	{cancelled, evConfirmed, ignored},
	{cancelled, evFailed, ignored},
	{cancelled, evTimedOut, ignored},
	{cancelled, evCancel, final},
	{cancelled, evExpiry, ignored},
	// The one Applied row that changes nothing: a history entry only
	// (contracts/events.md, CANCELLED -> CANCELLED), keeping the cancel reason.
	{cancelled, evReleased, to(cancelled, order.ReasonCustomer)},
}

func TestMatrixIsComplete(t *testing.T) {
	seen := map[[2]string]int{}
	for _, r := range matrix {
		seen[[2]string{string(r.from), string(r.event.Kind())}]++
	}
	for _, s := range order.AllStatuses() {
		for _, k := range order.AllEventKinds() {
			switch n := seen[[2]string{string(s), string(k)}]; n {
			case 1:
			case 0:
				t.Errorf("missing row: %s x %s", s, k)
			default:
				t.Errorf("duplicate rows (%d): %s x %s", n, s, k)
			}
		}
	}
	if want := len(order.AllStatuses()) * len(order.AllEventKinds()); len(matrix) != want {
		t.Errorf("matrix has %d rows, want exactly %d (states x events)", len(matrix), want)
	}
}

func TestTransitionMatrix(t *testing.T) {
	for _, r := range matrix {
		t.Run(string(r.from)+"/"+string(r.event.Kind()), func(t *testing.T) {
			in := orderIn(r.from)
			check(t, in, r.event, r.want)
		})
	}
}

// check runs Transition and compares the whole Outcome with want.
func check(t *testing.T, in order.Order, ev order.Event, want expect) {
	t.Helper()
	got, err := order.Transition(in, ev)

	if want.err != nil {
		if !errors.Is(err, want.err) {
			t.Fatalf("err = %v, want %v", err, want.err)
		}
		if !reflect.DeepEqual(got, order.Outcome{}) {
			t.Fatalf("on error the outcome must be zero, got %+v", got)
		}
		return
	}
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !want.applied {
		if got.Applied || got.Order != in || got.Effects != nil || got.History != (order.HistoryEntry{}) {
			t.Fatalf("want ignored (Applied=false, unchanged, no effects, no history), got %+v", got)
		}
		return
	}

	wantOrder := in
	wantOrder.Status = want.to
	wantOrder.StatusReason = want.reason
	wantOrder.CancelRequested = in.CancelRequested || want.cancelRequested
	wantOrder.Exception = want.exception
	if !got.Applied {
		t.Fatalf("want Applied=true, got false")
	}
	if got.Order != wantOrder {
		t.Fatalf("order:\n got %+v\nwant %+v", got.Order, wantOrder)
	}
	if !reflect.DeepEqual(got.Effects, want.effects) {
		t.Fatalf("effects: got %#v, want %#v", got.Effects, want.effects)
	}
	wantHistory := order.HistoryEntry{From: in.Status, To: want.to, Trigger: ev.Kind(), Reason: want.reason}
	if want.cancelRequested {
		wantHistory.Reason = ev.(order.CancelRequested).Reason
	}
	if got.History != wantHistory {
		t.Fatalf("history: got %+v, want %+v", got.History, wantHistory)
	}
}

// Cases beyond the 56 base rows: the second value of parameterised events,
// and orders that already carry a deferred cancel.
func TestTransitionVariants(t *testing.T) {
	deferred := func(s order.Status) order.Order {
		o := orderIn(s)
		o.CancelRequested = true
		return o
	}
	tests := []struct {
		name string
		in   order.Order
		ev   order.Event
		want expect
	}{
		{"pending cancel by ops", orderIn(pending), order.CancelRequested{Reason: order.ReasonOps},
			to(cancelled, order.ReasonOps, order.PublishOrderCancelled{Reason: order.ReasonOps})},
		{"reserved cancel by ops", orderIn(reserved), order.CancelRequested{Reason: order.ReasonOps},
			to(cancelled, order.ReasonOps, order.PublishOrderCancelled{Reason: order.ReasonOps})},
		{"rejected unknown sku", orderIn(pending), order.InventoryRejected{Reason: order.ReasonUnknownSKU},
			to(rejected, order.ReasonUnknownSKU)},
		{"rejected invalid quantity", orderIn(pending), order.InventoryRejected{Reason: order.ReasonInvalidQuantity},
			to(rejected, order.ReasonInvalidQuantity)},
		{"payment pending ops cancel is deferred", orderIn(payPend), order.CancelRequested{Reason: order.ReasonOps},
			expect{applied: true, to: payPend, cancelRequested: true}},

		// Deferred cancel already recorded: a repeat is a no-op (HTTP still answers 202).
		{"repeat cancel while payment pending", deferred(payPend), evCancel, ignored},
		{"repeat cancel while payment unknown", deferred(payUnk), evCancel, ignored},

		// The payment outcome resolves a deferred cancel (ADR-013).
		{"deferred then payment failed (pending)", deferred(payPend), evFailed,
			to(cancelled, order.ReasonPaymentFailed, order.PublishOrderCancelled{Reason: order.ReasonPaymentFailed})},
		{"deferred then payment failed (unknown)", deferred(payUnk), evFailed,
			to(cancelled, order.ReasonPaymentFailed, order.PublishOrderCancelled{Reason: order.ReasonPaymentFailed})},
		{"deferred then payment confirmed (pending)", deferred(payPend), evConfirmed,
			expect{applied: true, to: confirmed, exception: order.ExceptionCancelAfterCharge,
				effects: []order.Effect{order.PublishOrderConfirmed{}}}},
		{"deferred then payment confirmed (unknown)", deferred(payUnk), evConfirmed,
			expect{applied: true, to: confirmed, exception: order.ExceptionCancelAfterCharge,
				effects: []order.Effect{order.PublishOrderConfirmed{}}}},
		// The deferred flag survives the timeout.
		{"deferred then timeout keeps the flag", deferred(payPend), evTimedOut, to(payUnk, "")},
		{"deferred then expiry is ignored", deferred(payPend), evExpiry, ignored},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { check(t, tt.in, tt.ev, tt.want) })
	}
}

func allEvents() []order.Event {
	evs := []order.Event{evReserved, evInitiated, evConfirmed, evFailed, evTimedOut, evExpiry, evReleased,
		order.CancelRequested{Reason: order.ReasonCustomer}, order.CancelRequested{Reason: order.ReasonOps}}
	for _, r := range order.RejectReasons() {
		evs = append(evs, order.InventoryRejected{Reason: r})
	}
	return evs
}

func TestTerminalStatesNeverChange(t *testing.T) {
	for _, s := range order.AllStatuses() {
		if !s.IsTerminal() {
			continue
		}
		for _, flagged := range []bool{false, true} {
			in := orderIn(s)
			in.CancelRequested = flagged
			for _, ev := range allEvents() {
				got, err := order.Transition(in, ev)
				if _, isCancel := ev.(order.CancelRequested); isCancel {
					if !errors.Is(err, order.ErrOrderFinal) {
						t.Errorf("%s + %s: err = %v, want ErrOrderFinal", s, ev.Kind(), err)
					}
					continue
				}
				// InventoryReleased on CANCELLED is Applied (a history entry) but
				// changes nothing either: same order, no effects, From == To.
				historyOnly := s == cancelled && ev.Kind() == order.KindInventoryReleased
				if historyOnly && (!got.Applied || got.History.From != got.History.To) {
					t.Errorf("%s + %s: want a history-only entry, got %+v", s, ev.Kind(), got)
				}
				if err != nil || (got.Applied && !historyOnly) || got.Order != in || got.Effects != nil {
					t.Errorf("%s + %s changed an end state: %+v, err %v", s, ev.Kind(), got, err)
				}
			}
		}
	}
}

func TestTerminalSet(t *testing.T) {
	want := map[order.Status]bool{confirmed: true, cancelled: true, rejected: true}
	for _, s := range order.AllStatuses() {
		if s.IsTerminal() != want[s] {
			t.Errorf("%s.IsTerminal() = %v, want %v", s, s.IsTerminal(), want[s])
		}
	}
}

func TestInputIsNotMutated(t *testing.T) {
	for _, s := range order.AllStatuses() {
		for _, ev := range allEvents() {
			in := orderIn(s)
			before := in // Order is comparable, so this is a full copy
			out, _ := order.Transition(in, ev)
			if in != before {
				t.Fatalf("%s + %s mutated the input: before %+v, after %+v", s, ev.Kind(), before, in)
			}
			// Changing the output must not reach the input either.
			out.Order.Status = "TAMPERED"
			if in != before {
				t.Fatalf("%s + %s: output aliases input", s, ev.Kind())
			}
		}
	}
}

func TestDeterministic(t *testing.T) {
	for _, s := range order.AllStatuses() {
		for _, ev := range allEvents() {
			first, firstErr := order.Transition(orderIn(s), ev)
			for i := range 50 {
				got, err := order.Transition(orderIn(s), ev)
				// Wrapped errors are new values each call; compare their text.
				if !reflect.DeepEqual(got, first) || fmt.Sprint(err) != fmt.Sprint(firstErr) {
					t.Fatalf("%s + %s: run %d differs: %+v / %v vs %+v / %v", s, ev.Kind(), i, got, err, first, firstErr)
				}
			}
		}
	}
}

func TestInvalidInput(t *testing.T) {
	tests := []struct {
		name string
		in   order.Order
		ev   order.Event
		want error
	}{
		{"nil event", orderIn(pending), nil, order.ErrInvalidEvent},
		{"cancel with EXPIRED is not a request reason", orderIn(pending), order.CancelRequested{Reason: order.ReasonExpired}, order.ErrInvalidEvent},
		{"cancel with empty reason", orderIn(pending), order.CancelRequested{}, order.ErrInvalidEvent},
		{"rejected with cancel reason", orderIn(pending), order.InventoryRejected{Reason: order.ReasonCustomer}, order.ErrInvalidEvent},
		{"invalid event checked before end state", orderIn(confirmed), order.CancelRequested{}, order.ErrInvalidEvent},
		{"unknown status", order.Order{Status: "SHIPPED"}, evReserved, order.ErrInvalidOrder},
		{"empty status", order.Order{}, evReserved, order.ErrInvalidOrder},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := order.Transition(tt.in, tt.ev)
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
			if !reflect.DeepEqual(got, order.Outcome{}) {
				t.Fatalf("outcome must be zero on error, got %+v", got)
			}
		})
	}
}
