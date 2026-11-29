package events

import (
	"testing"
	"time"
)

func TestEnvelopeShape(t *testing.T) {
	at := time.Date(2026, 11, 29, 10, 15, 30, 123456789, time.FixedZone("EET", 2*3600))
	m := Meta{EventID: "e", OrderID: "o", CorrelationID: "c", CausationID: "k", OccurredAt: at}

	b, err := OrderConfirmed(m).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	// Exact bytes: field order as in the contract, version 1, UTC with
	// milliseconds and Z, producer, and data {} (never null).
	want := `{"eventId":"e","type":"OrderConfirmed","version":1,"occurredAt":"2026-11-29T08:15:30.123Z",` +
		`"orderId":"o","correlationId":"c","causationId":"k","producer":"order-orchestrator","data":{}}`
	if string(b) != want {
		t.Fatalf("got  %s\nwant %s", b, want)
	}

	b, _ = OrderCancelled(m, "CUSTOMER").Marshal()
	if want := `"data":{"reason":"CUSTOMER"}}`; string(b[len(b)-len(want):]) != want {
		t.Fatalf("cancelled data: %s", b)
	}
	b, _ = OrderCreated(m, OrderCreatedData{CustomerID: "u", Items: []Item{{SKU: "SKU-A1", Quantity: 2}}, TotalMinor: 10, Currency: "EGP"}).Marshal()
	if want := `"data":{"customerId":"u","items":[{"sku":"SKU-A1","quantity":2}],"totalMinor":10,"currency":"EGP"}}`; string(b[len(b)-len(want):]) != want {
		t.Fatalf("created data: %s", b)
	}
}
