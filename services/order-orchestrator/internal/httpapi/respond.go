package httpapi

import (
	"encoding/json"
	"net/http"
)

// Error codes (contracts/http.md, "Error format").
const (
	codeValidation          = "VALIDATION_FAILED"
	codeIdemKeyMissing      = "IDEMPOTENCY_KEY_MISSING"
	codeUnauthenticated     = "UNAUTHENTICATED"
	codeForbidden           = "FORBIDDEN"
	codeNotFound            = "NOT_FOUND"
	codeIdemKeyReused       = "IDEMPOTENCY_KEY_REUSED"
	codeInternal            = "INTERNAL"
	codeUpstreamUnavailable = "UPSTREAM_UNAVAILABLE"
	// codeNotImplemented is temporary (ADR-019): only POST /orders/{id}/cancel
	// uses it, until Task 16.
	codeNotImplemented = "NOT_IMPLEMENTED"

	msgInternal = "internal error"
)

// errorBody is the only shape a non-2xx response ever has.
type errorBody struct {
	Error         string `json:"error"`
	Message       string `json:"message"`
	CorrelationID string `json:"correlationId"`
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	writeJSON(w, status, errorBody{Error: code, Message: message, CorrelationID: CorrelationID(r.Context())})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		// Our own DTOs always marshal; fall back to a fixed body just in case.
		status, b = http.StatusInternalServerError, []byte(`{"error":"INTERNAL","message":"internal error","correlationId":""}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(append(b, '\n'))
}
