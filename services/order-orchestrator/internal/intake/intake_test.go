package intake

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

type fakeStore struct{ got store.NewOrder }

func (f *fakeStore) CreateOrder(_ context.Context, n store.NewOrder) (store.CreateResult, error) {
	f.got = n
	return store.CreateResult{Order: store.OrderRecord{ID: n.ID}}, nil
}

func validRequest() Request {
	return Request{
		CustomerID:     "3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01",
		IdempotencyKey: "key-1",
		CorrelationID:  "c0a8f1e2-4b3d-4c5e-8f6a-7b9c0d1e2f30",
		Items: []Item{
			{SKU: "SKU-KEYBOARD-01", Quantity: 2, UnitPriceMinor: 125000},
			{SKU: "SKU-MOUSE-02", Quantity: 1, UnitPriceMinor: 45000},
		},
		Currency: "EGP",
	}
}

func TestCreateOrderComputesTotalAndPassesEverything(t *testing.T) {
	fs := &fakeStore{}
	svc := &Service{store: fs, newID: func() string { return "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14" }}
	req := validRequest()
	if _, err := svc.CreateOrder(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if fs.got.TotalMinor != 295000 {
		t.Errorf("total = %d, want 295000 (2*125000 + 45000)", fs.got.TotalMinor)
	}
	wantHash, _ := RequestHash(req.Items, req.Currency)
	if fs.got.RequestHash != wantHash || fs.got.ID == "" || fs.got.Currency != "EGP" || len(fs.got.Items) != 2 {
		t.Errorf("unexpected NewOrder %+v", fs.got)
	}
}

func TestValidation(t *testing.T) {
	tests := []struct {
		name  string
		edit  func(*Request)
		field string
	}{
		{"customer not uuid", func(r *Request) { r.CustomerID = "alice" }, "customerId"},
		{"correlation not uuid", func(r *Request) { r.CorrelationID = "" }, "correlationId"},
		{"key missing", func(r *Request) { r.IdempotencyKey = "" }, "Idempotency-Key"},
		{"key bad chars", func(r *Request) { r.IdempotencyKey = "key with spaces" }, "Idempotency-Key"},
		{"key too long", func(r *Request) { r.IdempotencyKey = strings.Repeat("k", 129) }, "Idempotency-Key"},
		{"no items", func(r *Request) { r.Items = nil }, "items"},
		{"too many items", func(r *Request) {
			r.Items = nil
			for i := range MaxItems + 1 {
				r.Items = append(r.Items, Item{SKU: "SKU-" + strings.Repeat("A", i+1), Quantity: 1, UnitPriceMinor: 1})
			}
		}, "items"},
		{"lowercase sku", func(r *Request) { r.Items[0].SKU = "sku-1" }, "items[0].sku"},
		{"duplicate sku", func(r *Request) { r.Items[1].SKU = r.Items[0].SKU }, "items[1].sku"},
		{"zero quantity", func(r *Request) { r.Items[0].Quantity = 0 }, "items[0].quantity"},
		{"quantity too big", func(r *Request) { r.Items[0].Quantity = 1001 }, "items[0].quantity"},
		{"zero price", func(r *Request) { r.Items[1].UnitPriceMinor = 0 }, "items[1].unitPriceMinor"},
		{"lowercase currency", func(r *Request) { r.Currency = "egp" }, "currency"},
		{"total overflow", func(r *Request) {
			r.Items[0].Quantity, r.Items[0].UnitPriceMinor = 1000, MaxMinorAmount
		}, "items"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := validRequest()
			tt.edit(&req)
			_, err := New(&fakeStore{}).CreateOrder(context.Background(), req)
			var ve *ValidationError
			if !errors.As(err, &ve) || !errors.Is(err, ErrValidation) || ve.Field != tt.field {
				t.Fatalf("err = %v, want ValidationError on %s", err, tt.field)
			}
		})
	}
}

func TestRequestHash(t *testing.T) {
	base := validRequest()
	h := func(items []Item, cur string) [32]byte {
		t.Helper()
		v, err := RequestHash(items, cur)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	original := h(base.Items, base.Currency)

	reordered := []Item{base.Items[1], base.Items[0]}
	if h(reordered, base.Currency) != original {
		t.Error("same lines in another order must hash the same (items sorted by SKU)")
	}
	changed := func(edit func([]Item)) []Item {
		c := append([]Item(nil), base.Items...)
		edit(c)
		return c
	}
	cases := map[string][32]byte{
		"quantity": h(changed(func(c []Item) { c[0].Quantity++ }), base.Currency),
		"price":    h(changed(func(c []Item) { c[0].UnitPriceMinor++ }), base.Currency),
		"sku":      h(changed(func(c []Item) { c[0].SKU = "SKU-OTHER-01" }), base.Currency),
		"line":     h(base.Items[:1], base.Currency),
		"currency": h(base.Items, "USD"),
	}
	for what, got := range cases {
		if got == original {
			t.Errorf("changing %s must change the hash", what)
		}
	}
	if h(base.Items, base.Currency) != original {
		t.Error("hash is not deterministic")
	}
}
