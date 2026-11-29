// Package intake is the CreateOrder use case: validate the request, compute
// the total and the idempotency hash, and hand one complete NewOrder to the
// store, which writes it in a single transaction.
package intake

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

// Limits from contracts/ (schemas/common.schema.json and http.md).
const (
	MaxItems       = 50
	MaxQuantity    = 1000
	MaxMinorAmount = 1<<53 - 1 // exact in JavaScript and int64
)

var (
	skuRe      = regexp.MustCompile(`^[A-Z0-9][A-Z0-9-]{1,63}$`)
	currencyRe = regexp.MustCompile(`^[A-Z]{3}$`)
	idemKeyRe  = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
)

// ErrValidation is wrapped by every *ValidationError (HTTP 400).
var ErrValidation = errors.New("validation failed")

// ErrIdempotencyConflict: same key, different payload (HTTP 409).
var ErrIdempotencyConflict = store.ErrIdempotencyConflict

// ValidationError names the first invalid field.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string { return e.Field + " " + e.Message }
func (e *ValidationError) Unwrap() error { return ErrValidation }

func invalid(field, format string, args ...any) error {
	return &ValidationError{Field: field, Message: fmt.Sprintf(format, args...)}
}

// IsIdempotencyKey reports whether k is a well-formed Idempotency-Key. The
// HTTP layer uses it to answer 400 IDEMPOTENCY_KEY_MISSING before anything else.
func IsIdempotencyKey(k string) bool { return idemKeyRe.MatchString(k) }

// Item is one requested line. The client sends unitPriceMinor; there is no
// catalog service (ADR-009: simulation only).
type Item struct {
	SKU            string
	Quantity       int
	UnitPriceMinor int64
}

// Request is a validated-at-the-edge create-order call. CustomerID comes
// from the verified JWT, never from the body.
type Request struct {
	CustomerID     string
	IdempotencyKey string
	CorrelationID  string
	Items          []Item
	Currency       string
}

// Creator is the store dependency, an interface so the use case is unit-testable.
type Creator interface {
	CreateOrder(ctx context.Context, n store.NewOrder) (store.CreateResult, error)
}

// Service runs CreateOrder.
type Service struct {
	store Creator
	newID func() string
}

// New returns the use case. Order ids are random UUIDv4.
func New(s Creator) *Service { return &Service{store: s, newID: uuid.NewString} }

// CreateOrder validates req and creates the order, or returns the original
// order for a replayed Idempotency-Key with the same payload. A reused key
// with a different payload returns ErrIdempotencyConflict.
func (s *Service) CreateOrder(ctx context.Context, req Request) (store.CreateResult, error) {
	if err := validate(req); err != nil {
		return store.CreateResult{}, err
	}
	total, err := Total(req.Items)
	if err != nil {
		return store.CreateResult{}, err
	}
	hash, err := RequestHash(req.Items, req.Currency)
	if err != nil {
		return store.CreateResult{}, err
	}
	items := make([]store.Item, len(req.Items))
	for i, it := range req.Items {
		items[i] = store.Item{SKU: it.SKU, Quantity: it.Quantity, UnitPriceMinor: it.UnitPriceMinor}
	}
	res, err := s.store.CreateOrder(ctx, store.NewOrder{
		ID:             s.newID(),
		CustomerID:     strings.ToLower(req.CustomerID),
		IdempotencyKey: req.IdempotencyKey,
		RequestHash:    hash,
		CorrelationID:  strings.ToLower(req.CorrelationID),
		Items:          items,
		TotalMinor:     total,
		Currency:       req.Currency,
	})
	if err != nil {
		return store.CreateResult{}, fmt.Errorf("create order: %w", err)
	}
	return res, nil
}

func validate(r Request) error {
	if !isUUID(r.CustomerID) {
		return invalid("customerId", "must be a UUID")
	}
	if !isUUID(r.CorrelationID) {
		return invalid("correlationId", "must be a UUID")
	}
	if !IsIdempotencyKey(r.IdempotencyKey) {
		return invalid("Idempotency-Key", "must be 1 to 128 characters of A-Z a-z 0-9 _ -")
	}
	if len(r.Items) < 1 || len(r.Items) > MaxItems {
		return invalid("items", "must have 1 to %d lines", MaxItems)
	}
	seen := make(map[string]bool, len(r.Items))
	for i, it := range r.Items {
		f := fmt.Sprintf("items[%d]", i)
		switch {
		case !skuRe.MatchString(it.SKU):
			return invalid(f+".sku", "must match %s", skuRe)
		case seen[it.SKU]:
			return invalid(f+".sku", "duplicates an earlier line (%s)", it.SKU)
		case it.Quantity < 1 || it.Quantity > MaxQuantity:
			return invalid(f+".quantity", "must be an integer between 1 and %d", MaxQuantity)
		case it.UnitPriceMinor < 1 || it.UnitPriceMinor > MaxMinorAmount:
			return invalid(f+".unitPriceMinor", "must be an integer between 1 and %d", int64(MaxMinorAmount))
		}
		seen[it.SKU] = true
	}
	if !currencyRe.MatchString(r.Currency) {
		return invalid("currency", "must be an ISO-4217 code such as EGP")
	}
	return nil
}

// Total is sum(quantity * unitPriceMinor), computed by the Orchestrator
// (never taken from the client). Per-line values are bounded by validation
// (1000 * 2^53 fits in int64), and the running sum is checked against the
// contract maximum after every line, so it cannot overflow.
func Total(items []Item) (int64, error) {
	var total int64
	for _, it := range items {
		total += int64(it.Quantity) * it.UnitPriceMinor
		if total > MaxMinorAmount {
			return 0, invalid("items", "total exceeds %d minor units", int64(MaxMinorAmount))
		}
	}
	return total, nil
}

// canonicalItem fixes the JSON key order (alphabetical) and the field set.
type canonicalItem struct {
	Quantity       int    `json:"quantity"`
	SKU            string `json:"sku"`
	UnitPriceMinor int64  `json:"unitPriceMinor"`
}

type canonicalRequest struct {
	Currency string          `json:"currency"`
	Items    []canonicalItem `json:"items"`
}

// RequestHash is SHA-256 over the canonical request: items sorted by SKU,
// then currency, as compact JSON with sorted keys (contracts/http.md). SKUs
// are unique within an order, so the sort is total, and a client that
// resends the same lines in another order gets its original order back.
func RequestHash(items []Item, currency string) ([32]byte, error) {
	c := canonicalRequest{Currency: currency, Items: make([]canonicalItem, len(items))}
	for i, it := range items {
		c.Items[i] = canonicalItem{Quantity: it.Quantity, SKU: it.SKU, UnitPriceMinor: it.UnitPriceMinor}
	}
	slices.SortFunc(c.Items, func(a, b canonicalItem) int { return strings.Compare(a.SKU, b.SKU) })
	b, err := json.Marshal(c)
	if err != nil {
		return [32]byte{}, fmt.Errorf("canonical request: %w", err)
	}
	return sha256.Sum256(b), nil
}

func isUUID(s string) bool {
	_, err := uuid.Parse(s)
	return err == nil && len(s) == 36
}
