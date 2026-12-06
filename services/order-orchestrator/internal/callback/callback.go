// Package callback receives the payment adapter's signed callbacks
// (POST /internal/payment-callbacks, contracts/http.md, rule 12).
//
// Verification order, exactly as the contract says, and nothing is parsed before
// the signature is verified:
//
//  1. read the RAW body bytes (at most 64 KiB); do not parse;
//  2. X-OF-Timestamp present, decimal seconds, within 5 minutes of server time in
//     BOTH directions, else 401;
//  3. HMAC-SHA256(secret, timestamp + "." + raw bytes) compared with hmac.Equal
//     (constant time) against the hex-decoded X-OF-Signature, else 401;
//  4. only then parse and strictly validate the JSON, else 400;
//  5. one transaction: callback_inbox dedupe first, then the shared outcome path
//     (store.ApplyCallback). A duplicate is 200 and changes nothing.
//
// The signature and the body of a request are never logged.
package callback

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/google/uuid"
)

// MaxBody is the largest callback body accepted (64 KiB).
const MaxBody = 64 << 10

// MaxSkew is how far X-OF-Timestamp may be from server time, in either direction.
const MaxSkew = 5 * time.Minute

// Store applies a verified callback.
type Store interface {
	ApplyCallback(ctx context.Context, c store.Callback) (store.CallbackResult, error)
}

// Handler serves POST /internal/payment-callbacks.
type Handler struct {
	secret []byte
	st     Store
	log    *slog.Logger
	now    func() time.Time
	// CorrelationID returns the request's correlation id (set by the API middleware).
	correlationID func(context.Context) string
	unavailable   func(error) bool
}

// New returns the handler. secret is PAYMENT_CALLBACK_SECRET.
func New(secret string, st Store, log *slog.Logger, correlationID func(context.Context) string, unavailable func(error) bool) *Handler {
	return &Handler{
		secret: []byte(secret), st: st, log: log.With("component", "payment-callbacks"),
		now: time.Now, correlationID: correlationID, unavailable: unavailable,
	}
}

// WithClock replaces the clock (tests).
func (h *Handler) WithClock(now func() time.Time) *Handler { h.now = now; return h }

var decimalSeconds = regexp.MustCompile(`^[0-9]{1,12}$`)

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// 1. Raw bytes, size-limited, NOT parsed.
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			h.reject(w, r, http.StatusBadRequest, "VALIDATION_FAILED", "body too large", "body over 64 KiB")
			return
		}
		h.reject(w, r, http.StatusBadRequest, "VALIDATION_FAILED", "unreadable body", "read error")
		return
	}

	// 2. Timestamp: present, decimal seconds, within 5 minutes both ways.
	ts := r.Header.Get("X-OF-Timestamp")
	if !decimalSeconds.MatchString(ts) {
		h.reject(w, r, http.StatusUnauthorized, "UNAUTHENTICATED", "invalid signature", "timestamp missing or not decimal seconds")
		return
	}
	sec, _ := strconv.ParseInt(ts, 10, 64)
	if skew := h.now().Sub(time.Unix(sec, 0)); skew > MaxSkew || skew < -MaxSkew {
		h.reject(w, r, http.StatusUnauthorized, "UNAUTHENTICATED", "invalid signature", "timestamp outside the 5 minute window")
		return
	}

	// 3. HMAC over timestamp + "." + the raw bytes, constant-time compare.
	sent, err := hex.DecodeString(r.Header.Get("X-OF-Signature"))
	if err != nil || len(sent) != sha256.Size {
		h.reject(w, r, http.StatusUnauthorized, "UNAUTHENTICATED", "invalid signature", "signature missing or not hex")
		return
	}
	mac := hmac.New(sha256.New, h.secret)
	mac.Write([]byte(ts))
	mac.Write([]byte{'.'})
	mac.Write(raw)
	if !hmac.Equal(mac.Sum(nil), sent) {
		h.reject(w, r, http.StatusUnauthorized, "UNAUTHENTICATED", "invalid signature", "signature mismatch")
		return
	}

	// 4. Only now parse, strictly.
	cb, problem := parse(raw)
	if problem != "" {
		h.reject(w, r, http.StatusBadRequest, "VALIDATION_FAILED", problem, "verified body failed validation: "+problem)
		return
	}
	log := h.log.With("correlationId", h.correlationID(ctx), "orderId", cb.OrderID, "attemptId", cb.AttemptID,
		"providerEventId", cb.ProviderEventID, "outcome", cb.Status)

	// 5. Inbox + shared outcome path, one transaction.
	res, err := h.st.ApplyCallback(ctx, cb)
	if err != nil {
		if h.unavailable(err) || ctx.Err() != nil {
			log.WarnContext(ctx, "callback not stored: database unavailable (the adapter retries)", "err", err)
			metrics.CallbacksReceived.WithLabelValues("unavailable").Inc()
			writeError(w, http.StatusServiceUnavailable, "UPSTREAM_UNAVAILABLE", "database unavailable", h.correlationID(ctx))
			return
		}
		metrics.CallbacksReceived.WithLabelValues("unavailable").Inc()
		log.ErrorContext(ctx, "callback not stored", "err", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL", "internal error", h.correlationID(ctx))
		return
	}
	metrics.CallbacksReceived.WithLabelValues(callbackResult(res.Kind)).Inc()
	switch res.Kind {
	case store.CallbackUnknownAttempt:
		log.ErrorContext(ctx, "callback for an unknown payment attempt: rejected, nothing stored")
		writeError(w, http.StatusBadRequest, "VALIDATION_FAILED", "unknown attemptId", h.correlationID(ctx))
		return
	case store.CallbackOrderMismatch:
		log.ErrorContext(ctx, "callback orderId does not match the attempt's order: rejected, nothing stored")
		writeError(w, http.StatusBadRequest, "VALIDATION_FAILED", "orderId does not match the attempt", h.correlationID(ctx))
		return
	case store.CallbackDuplicate:
		log.InfoContext(ctx, "duplicate callback (providerEventId already in the inbox): nothing done")
		writeResult(w, cb.ProviderEventID, "DUPLICATE")
	case string(store.SettleStale):
		log.WarnContext(ctx, "stale callback: the attempt already has this outcome; nothing changed", "previous", res.Previous)
		writeResult(w, cb.ProviderEventID, "IGNORED")
	case string(store.SettleContradiction):
		log.ErrorContext(ctx, "callback CONTRADICTS the stored payment outcome: nothing changed, order flagged for a human",
			"stored", res.Previous, "received", cb.Status)
		writeResult(w, cb.ProviderEventID, "IGNORED")
	default:
		log.InfoContext(ctx, "payment callback applied", "previous", res.Previous)
		metrics.PaymentOutcomes.WithLabelValues(cb.Status, "callback").Inc()
		writeResult(w, cb.ProviderEventID, "APPLIED")
	}
}

// reject answers an unverified or invalid request. The log line has the reason
// only: never the signature, never the body.
func (h *Handler) reject(w http.ResponseWriter, r *http.Request, status int, code, message, reason string) {
	metrics.CallbacksReceived.WithLabelValues(rejectResult(status, reason)).Inc()
	lvl := slog.LevelWarn
	h.log.Log(r.Context(), lvl, "payment callback rejected", "status", status, "reason", reason,
		"correlationId", h.correlationID(r.Context()))
	writeError(w, status, code, message, h.correlationID(r.Context()))
}

type body struct {
	ProviderEventID *string `json:"providerEventId"`
	AttemptID       *string `json:"attemptId"`
	OrderID         *string `json:"orderId"`
	Status          *string `json:"status"`
	OccurredAt      *string `json:"occurredAt"`
}

// parse validates the verified body strictly: exactly the five contract fields,
// UUID ids, status CONFIRMED or FAILED, occurredAt ISO-8601 UTC ending in Z.
func parse(raw []byte) (store.Callback, string) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var b body
	if err := dec.Decode(&b); err != nil {
		return store.Callback{}, "malformed JSON body"
	}
	if dec.More() {
		return store.Callback{}, "trailing data after the JSON object"
	}
	if b.ProviderEventID == nil || b.AttemptID == nil || b.OrderID == nil || b.Status == nil || b.OccurredAt == nil {
		return store.Callback{}, "providerEventId, attemptId, orderId, status and occurredAt are required"
	}
	for name, v := range map[string]string{"providerEventId": *b.ProviderEventID, "attemptId": *b.AttemptID, "orderId": *b.OrderID} {
		if u, err := uuid.Parse(v); err != nil || len(v) != 36 || u.String() != v {
			return store.Callback{}, name + " must be a lowercase UUID"
		}
	}
	if *b.Status != store.AttemptConfirmed && *b.Status != store.AttemptFailed {
		return store.Callback{}, "status must be CONFIRMED or FAILED"
	}
	if t, err := time.Parse(time.RFC3339Nano, *b.OccurredAt); err != nil || t.Location() != time.UTC || (*b.OccurredAt)[len(*b.OccurredAt)-1] != 'Z' {
		return store.Callback{}, "occurredAt must be ISO-8601 UTC ending in Z"
	}
	return store.Callback{ProviderEventID: *b.ProviderEventID, AttemptID: *b.AttemptID, OrderID: *b.OrderID, Status: *b.Status}, ""
}

func writeResult(w http.ResponseWriter, providerEventID, result string) {
	writeJSON(w, http.StatusOK, map[string]string{"providerEventId": providerEventID, "result": result})
}

func writeError(w http.ResponseWriter, status int, code, message, correlationID string) {
	writeJSON(w, status, map[string]string{"error": code, "message": message, "correlationId": correlationID})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// rejectResult is the metric label of a request rejected before the store: a bad or
// missing timestamp, a bad signature, or an invalid (verified) body.
func rejectResult(status int, reason string) string {
	switch {
	case status == http.StatusUnauthorized && strings.HasPrefix(reason, "timestamp"):
		return "rejected_timestamp"
	case status == http.StatusUnauthorized:
		return "rejected_signature"
	default:
		return "invalid"
	}
}

// callbackResult is the metric label of a verified callback the store answered.
func callbackResult(kind string) string {
	switch kind {
	case store.CallbackUnknownAttempt, store.CallbackOrderMismatch:
		return "invalid"
	case store.CallbackDuplicate:
		return "duplicate"
	case string(store.SettleStale):
		return "stale"
	case string(store.SettleContradiction):
		return "contradiction"
	default:
		return "applied"
	}
}
