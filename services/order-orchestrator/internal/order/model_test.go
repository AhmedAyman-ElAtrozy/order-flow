package order_test

// Exhaustive model test of the pure order.Transition (Task 23): EVERY sequence of
// 1 to 6 events from the eight below, starting from PENDING, is played through
// Transition exactly as the system would (applied outcomes replace the order, an
// unapplied one or ErrOrderFinal changes nothing). After every step the safety
// properties are checked. 8 + 8^2 + ... + 8^6 = 299,592 sequences.
//
// The core property (rule 13): NO OrderCancelled (which makes Inventory release the
// stock) while a charge may have succeeded, i.e. after a payment was initiated,
// unless that payment FAILED.

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
)

var modelEvents = []order.Event{
	order.InventoryReserved{},
	order.PaymentInitiated{},
	order.CancelRequested{Reason: order.ReasonCustomer},
	order.PaymentTimedOut{},
	order.PaymentConfirmed{},
	order.PaymentFailed{},
	order.ExpiryElapsed{},
	order.InventoryRejected{Reason: order.ReasonOutOfStock},
}

type transitionFn func(order.Order, order.Event) (order.Outcome, error)

// run is the history of one sequence.
type run struct {
	tr                   transitionFn
	o                    order.Order
	paymentInitiated     bool // a PaymentInitiated was applied: from now on a charge may succeed
	paymentFailed        bool // a PaymentFailed was applied
	cancelledEvents      int
	confirmedEvents      int
	everConfirmed        bool
	terminalSince        int // index of the step that reached an end state, -1 if none
	terminalValue        order.Order
	cancelAfterChargeSet bool
}

func describe(seq []order.Event) string {
	names := make([]string, len(seq))
	for i, e := range seq {
		names[i] = string(e.Kind())
	}
	return strings.Join(names, " -> ")
}

// step applies one event and checks every property; it returns a non-empty
// violation message on the first broken property.
func (r *run) step(i int, e order.Event) string {
	before := r.o
	out, err := r.tr(r.o, e)
	if err != nil {
		if errors.Is(err, order.ErrOrderFinal) && before.Status.IsTerminal() {
			return "" // cancel in an end state: 409, nothing changes
		}
		return fmt.Sprintf("unexpected error at step %d: %v", i, err)
	}
	if !out.Applied {
		if out.Order != before || len(out.Effects) != 0 {
			return fmt.Sprintf("step %d: Applied=false but the order or effects changed", i)
		}
		return ""
	}
	if r.terminalSince >= 0 && out.Order != r.terminalValue {
		return fmt.Sprintf("step %d: %s changed an END state %s -> %s", i, e.Kind(), r.terminalValue.Status, out.Order.Status)
	}
	for _, eff := range out.Effects {
		switch eff.(type) {
		case order.PublishOrderCancelled:
			r.cancelledEvents++
			// The core property: release only if no payment ever started, or it failed.
			if r.paymentInitiated && !(e.Kind() == order.KindPaymentFailed) {
				return fmt.Sprintf("step %d: OrderCancelled (stock release) by %s after a payment was initiated and did not fail", i, e.Kind())
			}
		case order.PublishOrderConfirmed:
			r.confirmedEvents++
		}
	}
	switch e.(type) {
	case order.PaymentInitiated:
		r.paymentInitiated = true
	case order.PaymentFailed:
		r.paymentFailed = true
	}
	if r.everConfirmed && out.Order.Status == order.StatusCancelled {
		return fmt.Sprintf("step %d: a CONFIRMED order became CANCELLED", i)
	}
	if out.Order.Status == order.StatusConfirmed {
		r.everConfirmed = true
		if before.CancelRequested && out.Order.Exception != order.ExceptionCancelAfterCharge {
			return fmt.Sprintf("step %d: confirmed after a deferred cancel without CANCEL_AFTER_CHARGE", i)
		}
	}
	if out.Order.Status == order.StatusCancelled && r.paymentInitiated && out.Order.StatusReason != order.ReasonPaymentFailed {
		return fmt.Sprintf("step %d: cancelled with reason %s after a payment started (want PAYMENT_FAILED)", i, out.Order.StatusReason)
	}
	if r.cancelledEvents > 1 || r.confirmedEvents > 1 {
		return fmt.Sprintf("step %d: %d OrderCancelled and %d OrderConfirmed in one run", i, r.cancelledEvents, r.confirmedEvents)
	}
	if r.cancelledEvents > 0 && r.confirmedEvents > 0 {
		return fmt.Sprintf("step %d: both OrderCancelled and OrderConfirmed in one run", i)
	}
	r.o = out.Order
	if r.terminalSince < 0 && r.o.Status.IsTerminal() {
		r.terminalSince, r.terminalValue = i, r.o
	}
	return ""
}

var modelStart = order.Order{ID: "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14", CustomerID: "3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01", Status: order.StatusPending}

// explore walks every sequence of 1..6 events with tr and returns the first
// violation ("" if none), the number of sequences and the final-state counts.
func explore(tr transitionFn) (violation string, sequences int, stats map[order.Status]int) {
	stats = map[order.Status]int{}
	var walk func(r run, seq []order.Event) bool
	walk = func(r run, seq []order.Event) bool {
		if len(seq) > 0 {
			sequences++
			stats[r.o.Status]++
		}
		if len(seq) == 6 {
			return true
		}
		for _, e := range modelEvents {
			next := r // value copy: each branch has its own history
			if msg := next.step(len(seq), e); msg != "" {
				violation = msg + "\n  sequence: " + describe(append(append([]order.Event(nil), seq...), e))
				return false
			}
			if !walk(next, append(append([]order.Event(nil), seq...), e)) {
				return false
			}
		}
		return true
	}
	walk(run{tr: tr, o: modelStart, terminalSince: -1}, nil)
	return violation, sequences, stats
}

func TestModelEverySequenceUpToSixEventsIsSafe(t *testing.T) {
	violation, sequences, stats := explore(order.Transition)
	if violation != "" {
		t.Fatal(violation)
	}
	if sequences != 299592 {
		t.Errorf("explored %d sequences, want 299592", sequences)
	}
	t.Logf("%d sequences checked; final states: %v", sequences, stats)
}

// Negative controls: the explorer must SEE a broken domain. Each mutation wraps the
// real Transition and breaks one rule; explore must report it.
func TestModelCatchesBrokenDomains(t *testing.T) {
	mutations := map[string]struct {
		tr   transitionFn
		want string
	}{
		"cancel executed (stock released) while PAYMENT_PENDING": {
			tr: func(o order.Order, e order.Event) (order.Outcome, error) {
				if _, ok := e.(order.CancelRequested); ok && o.Status == order.StatusPaymentPending {
					n := o
					n.Status, n.StatusReason = order.StatusCancelled, order.ReasonCustomer
					return order.Outcome{Order: n, Applied: true, Effects: []order.Effect{order.PublishOrderCancelled{Reason: order.ReasonCustomer}},
						History: order.HistoryEntry{From: o.Status, To: n.Status, Trigger: e.Kind(), Reason: n.StatusReason}}, nil
				}
				return order.Transition(o, e)
			},
			want: "OrderCancelled (stock release)",
		},
		"a CANCELLED order confirmed by a late payment": {
			tr: func(o order.Order, e order.Event) (order.Outcome, error) {
				if _, ok := e.(order.PaymentConfirmed); ok && o.Status == order.StatusCancelled {
					n := o
					n.Status, n.StatusReason = order.StatusConfirmed, order.ReasonNone
					return order.Outcome{Order: n, Applied: true, Effects: []order.Effect{order.PublishOrderConfirmed{}},
						History: order.HistoryEntry{From: o.Status, To: n.Status, Trigger: e.Kind()}}, nil
				}
				return order.Transition(o, e)
			},
			want: "changed an END state",
		},
		"deferred cancel forgotten on confirm (no CANCEL_AFTER_CHARGE)": {
			tr: func(o order.Order, e order.Event) (order.Outcome, error) {
				out, err := order.Transition(o, e)
				if _, ok := e.(order.PaymentConfirmed); ok && err == nil {
					out.Order.Exception = order.ExceptionNone
				}
				return out, err
			},
			want: "without CANCEL_AFTER_CHARGE",
		},
	}
	for name, m := range mutations {
		violation, _, _ := explore(m.tr)
		if !strings.Contains(violation, m.want) {
			t.Errorf("%s: explorer reported %q, want a violation containing %q", name, violation, m.want)
		} else {
			t.Logf("%s: caught: %s", name, strings.ReplaceAll(violation, "\n", " |"))
		}
	}
}
