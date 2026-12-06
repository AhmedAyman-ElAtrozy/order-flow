package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/intake"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

const maxBodyBytes = 64 << 10

// ---- DTOs (contracts/http.md) ----

type createOrderBody struct {
	Items    []itemJSON `json:"items"`
	Currency string     `json:"currency"`
}

type itemJSON struct {
	SKU            string `json:"sku"`
	Quantity       int    `json:"quantity"`
	UnitPriceMinor int64  `json:"unitPriceMinor"`
}

type orderJSON struct {
	OrderID         string     `json:"orderId"`
	CustomerID      string     `json:"customerId"`
	Status          string     `json:"status"`
	StatusReason    *string    `json:"statusReason"`
	CancelRequested bool       `json:"cancelRequested"`
	Items           []itemJSON `json:"items"`
	TotalMinor      int64      `json:"totalMinor"`
	Currency        string     `json:"currency"`
	CreatedAt       string     `json:"createdAt"`
	UpdatedAt       string     `json:"updatedAt"`
}

type historyJSON struct {
	OrderID string             `json:"orderId"`
	Entries []historyEntryJSON `json:"entries"`
}

type historyEntryJSON struct {
	OccurredAt string  `json:"occurredAt"`
	FromStatus *string `json:"fromStatus"`
	ToStatus   string  `json:"toStatus"`
	Reason     *string `json:"reason"`
	Trigger    string  `json:"trigger"`
}

// timestamp formats UTC with millisecond precision and a Z suffix.
func timestamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func toOrderJSON(r store.OrderRecord) orderJSON {
	items := make([]itemJSON, len(r.Items))
	for i, it := range r.Items {
		items[i] = itemJSON{SKU: it.SKU, Quantity: it.Quantity, UnitPriceMinor: it.UnitPriceMinor}
	}
	return orderJSON{
		OrderID:         r.ID,
		CustomerID:      r.CustomerID,
		Status:          string(r.Status),
		StatusReason:    nullable(string(r.StatusReason)),
		CancelRequested: r.CancelRequested,
		Items:           items,
		TotalMinor:      r.TotalMinor,
		Currency:        r.Currency,
		CreatedAt:       timestamp(r.CreatedAt),
		UpdatedAt:       timestamp(r.UpdatedAt),
	}
}

// ---- handlers ----

// createOrder: POST /orders. Only customers create orders; customerId is
// the token's sub, never a body field.
func (a *api) createOrder(w http.ResponseWriter, r *http.Request, p Principal) {
	if p.Role != RoleCustomer {
		writeError(w, r, http.StatusForbidden, codeForbidden, "only customers can create orders")
		return
	}
	// The key is checked before the body: a request without a valid key
	// must never reach the database (rule 10).
	key := r.Header.Get("Idempotency-Key")
	if !intake.IsIdempotencyKey(key) {
		writeError(w, r, http.StatusBadRequest, codeIdemKeyMissing,
			"Idempotency-Key header is required: 1 to 128 characters of A-Z a-z 0-9 _ -")
		return
	}
	body, err := decodeBody(w, r)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, codeValidation, err.Error())
		return
	}
	items := make([]intake.Item, len(body.Items))
	for i, it := range body.Items {
		items[i] = intake.Item{SKU: it.SKU, Quantity: it.Quantity, UnitPriceMinor: it.UnitPriceMinor}
	}

	res, err := a.Creator.CreateOrder(r.Context(), intake.Request{
		CustomerID:     p.Subject,
		IdempotencyKey: key,
		CorrelationID:  CorrelationID(r.Context()),
		Items:          items,
		Currency:       body.Currency,
	})
	var ve *intake.ValidationError
	switch {
	case err == nil:
	case errors.As(err, &ve):
		writeError(w, r, http.StatusBadRequest, codeValidation, ve.Error())
		return
	case errors.Is(err, intake.ErrIdempotencyConflict):
		writeError(w, r, http.StatusConflict, codeIdemKeyReused,
			"Idempotency-Key was already used with a different request body")
		return
	default:
		a.storeError(w, r, err)
		return
	}

	setOrderID(r.Context(), res.Order.ID)
	msg := "order created"
	if res.Replayed {
		msg = "order create replayed"
	} else {
		metrics.OrdersCreated.Inc()
	}
	a.Log.InfoContext(r.Context(), msg, "orderId", res.Order.ID, "correlationId", CorrelationID(r.Context()),
		"customerId", res.Order.CustomerID, "totalMinor", res.Order.TotalMinor, "currency", res.Order.Currency)

	// The same status and body for the first call and every replay (rule 10):
	// res.Order is the order as created in both cases.
	w.Header().Set("Location", "/orders/"+res.Order.ID)
	writeJSON(w, http.StatusCreated, toOrderJSON(res.Order))
}

// owner scopes reads: customers see only their own orders (another
// customer's order is 404, rule 16); support and ops_admin see any.
func owner(p Principal) string {
	if p.Role == RoleCustomer {
		return p.Subject
	}
	return ""
}

func (a *api) getOrder(w http.ResponseWriter, r *http.Request, p Principal) {
	id := strings.ToLower(r.PathValue("id"))
	setOrderID(r.Context(), id)
	rec, err := a.Reader.GetOrder(r.Context(), id, owner(p))
	if err != nil {
		a.readError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toOrderJSON(rec))
}

func (a *api) getHistory(w http.ResponseWriter, r *http.Request, p Principal) {
	id := strings.ToLower(r.PathValue("id"))
	setOrderID(r.Context(), id)
	rows, err := a.Reader.GetHistory(r.Context(), id, owner(p))
	if err != nil {
		a.readError(w, r, err)
		return
	}
	out := historyJSON{OrderID: id, Entries: make([]historyEntryJSON, len(rows))}
	for i, h := range rows {
		out.Entries[i] = historyEntryJSON{
			OccurredAt: timestamp(h.At),
			FromStatus: nullable(string(h.From)),
			ToStatus:   string(h.To),
			Reason:     nullable(string(h.Reason)),
			Trigger:    string(h.Trigger),
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// deferredCancelJSON is the 202 body for a cancel that is recorded but not
// executed (contracts/http.md, POST /orders/{id}/cancel).
type deferredCancelJSON struct {
	OrderID         string `json:"orderId"`
	Status          string `json:"status"`
	CancelRequested bool   `json:"cancelRequested"`
}

// cancelOrder: POST /orders/{id}/cancel (Task 16).
//
//	customer  -> own orders only (another customer's order: 404), reason CUSTOMER
//	ops_admin -> any order, reason OPS
//	support   -> 403
//
// 200 + the order (now CANCELLED) | 202 deferred (PAYMENT_PENDING/UNKNOWN,
// rule 13) | 409 INVALID_STATE (CONFIRMED, CANCELLED, REJECTED_OUT_OF_STOCK).
// The reason comes from the role, never from a body (rule 16).
func (a *api) cancelOrder(w http.ResponseWriter, r *http.Request, p Principal) {
	if p.Role != RoleCustomer && p.Role != RoleOpsAdmin {
		writeError(w, r, http.StatusForbidden, codeForbidden, "only the owner or ops_admin can cancel")
		return
	}
	id := strings.ToLower(r.PathValue("id"))
	setOrderID(r.Context(), id)
	reason := order.ReasonCustomer
	if p.Role == RoleOpsAdmin {
		reason = order.ReasonOps
	}
	corr := CorrelationID(r.Context())
	// HTTP-caused: causationId = the request's correlationId (contracts/events.md).
	res, err := a.Canceller.Cancel(r.Context(), id, owner(p), reason, store.Cause{CorrelationID: corr, CausationID: corr})
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, r, http.StatusNotFound, codeNotFound, "order not found")
		return
	case errors.Is(err, order.ErrOrderFinal):
		writeError(w, r, http.StatusConflict, codeInvalidState, "the order can no longer be cancelled")
		return
	case err != nil:
		a.storeError(w, r, err)
		return
	}
	if res.Deferred {
		a.Log.InfoContext(r.Context(), "cancel deferred (payment outcome unknown)", "orderId", id, "correlationId", corr, "status", res.Order.Status)
		writeJSON(w, http.StatusAccepted, deferredCancelJSON{OrderID: id, Status: string(res.Order.Status), CancelRequested: true})
		return
	}
	a.Log.InfoContext(r.Context(), "order cancelled", "orderId", id, "correlationId", corr, "reason", reason)
	writeJSON(w, http.StatusOK, toOrderJSON(res.Order))
}

// ---- error mapping ----

func (a *api) readError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, r, http.StatusNotFound, codeNotFound, "order not found")
		return
	}
	a.storeError(w, r, err)
}

// storeError: an unreachable or slow database is 503 (retry later); anything
// else is a bug, 500. The client never sees err itself.
func (a *api) storeError(w http.ResponseWriter, r *http.Request, err error) {
	ri := info(r.Context())
	// A request whose own deadline passed is "too slow", not "broken".
	if store.IsUnavailable(err) || r.Context().Err() != nil {
		a.Log.WarnContext(r.Context(), "database unavailable", "err", err, "orderId", ri.orderID, "correlationId", CorrelationID(r.Context()))
		writeError(w, r, http.StatusServiceUnavailable, codeUpstreamUnavailable, "a dependency is unavailable, retry later")
		return
	}
	a.Log.ErrorContext(r.Context(), "internal error", "err", err, "orderId", ri.orderID, "correlationId", CorrelationID(r.Context()))
	writeError(w, r, http.StatusInternalServerError, codeInternal, msgInternal)
}

// decodeBody reads one JSON object: at most 64 KiB, no unknown fields
// (like the gateway's forbidNonWhitelisted), nothing after it.
func decodeBody(w http.ResponseWriter, r *http.Request) (createOrderBody, error) {
	var body createOrderBody
	if ct := r.Header.Get("Content-Type"); ct != "" {
		if mt, _, err := mime.ParseMediaType(ct); err != nil || mt != "application/json" {
			return body, errors.New("Content-Type must be application/json")
		}
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		return body, describeJSONError(err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return body, errors.New("body must contain a single JSON object")
	}
	return body, nil
}

// describeJSONError turns decoder errors into short client messages about
// the client's own input (field names and types only).
func describeJSONError(err error) error {
	var typeErr *json.UnmarshalTypeError
	var syntaxErr *json.SyntaxError
	var maxErr *http.MaxBytesError
	switch {
	case errors.As(err, &maxErr):
		return fmt.Errorf("body larger than %d bytes", maxBodyBytes)
	case errors.As(err, &typeErr):
		return fmt.Errorf("%s must be %s", typeErr.Field, typeErr.Type)
	case errors.As(err, &syntaxErr), errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("body is not valid JSON")
	case errors.Is(err, io.EOF):
		return errors.New("body is required")
	case strings.HasPrefix(err.Error(), "json: unknown field "):
		return fmt.Errorf("unknown field %s", strings.TrimPrefix(err.Error(), "json: unknown field "))
	}
	return errors.New("body is not a valid JSON object")
}
