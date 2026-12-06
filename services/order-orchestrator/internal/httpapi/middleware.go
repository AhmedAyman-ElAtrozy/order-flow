package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/google/uuid"
)

// HeaderCorrelationID carries the flow id (contracts/http.md).
const HeaderCorrelationID = "X-Correlation-Id"

type ctxKey int

const (
	keyCorrelation ctxKey = iota
	keyRequestInfo
	keyPrincipal
)

// requestInfo is filled by handlers and read by the request log, so the one
// log line per request also carries orderId.
type requestInfo struct {
	orderID string
	role    Role
	status  int
}

// CorrelationID returns the request's correlation id ("" outside a request).
func CorrelationID(ctx context.Context) string {
	s, _ := ctx.Value(keyCorrelation).(string)
	return s
}

func info(ctx context.Context) *requestInfo {
	ri, _ := ctx.Value(keyRequestInfo).(*requestInfo)
	if ri == nil {
		return &requestInfo{}
	}
	return ri
}

func setOrderID(ctx context.Context, id string) { info(ctx).orderID = id }

// withCorrelation reads X-Correlation-Id set by the gateway, or generates
// one when it is missing or not a UUID, and echoes it on the response. The
// gateway generates it per request; the Orchestrator keeps it.
func (a *api) withCorrelation(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.ToLower(strings.TrimSpace(r.Header.Get(HeaderCorrelationID)))
		if u, err := uuid.Parse(id); err != nil || len(id) != 36 {
			id = uuid.NewString()
		} else {
			id = u.String()
		}
		w.Header().Set(HeaderCorrelationID, id)
		ctx := context.WithValue(r.Context(), keyCorrelation, id)
		ctx = context.WithValue(ctx, keyRequestInfo, &requestInfo{})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// withRequestLog writes one JSON log line per request. It never logs the
// Authorization header or bodies.
func (a *api) withRequestLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		ri := info(r.Context())
		attrs := []slog.Attr{
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", rec.status),
			slog.Int64("durationMs", time.Since(start).Milliseconds()),
			slog.String("correlationId", CorrelationID(r.Context())),
		}
		if ri.orderID != "" {
			attrs = append(attrs, slog.String("orderId", ri.orderID))
		}
		if ri.role != "" {
			attrs = append(attrs, slog.String("role", string(ri.role)))
		}
		level := slog.LevelInfo
		if rec.status >= 500 {
			level = slog.LevelError
		}
		a.Log.LogAttrs(r.Context(), level, "http request", attrs...)
		route, class := a.routeOf(r), metrics.StatusClass(rec.status)
		method := metrics.Method(r.Method)
		metrics.HTTPRequests.WithLabelValues(route, method, class).Inc()
		metrics.HTTPDuration.WithLabelValues(route, method, class).Observe(time.Since(start).Seconds())
	})
}

// withRecover turns a panic in a handler into a generic 500. Nothing in this
// service panics on purpose; this is the last line of defence so a bug
// never leaks a stack trace to the client.
func (a *api) withRecover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				a.Log.ErrorContext(r.Context(), "handler panic", "panic", v, "correlationId", CorrelationID(r.Context()))
				writeError(w, r, http.StatusInternalServerError, codeInternal, msgInternal)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (a *api) withTimeout(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), a.RequestTimeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// msgUnauthenticated is the one 401 message, whatever failed (no header, another
// scheme, a bad token), the same text as the gateway's. A caller cannot tell which
// check rejected it (Task 25, attack F3d).
const msgUnauthenticated = "missing or invalid token"

// authed verifies "Authorization: Bearer <jwt>" and puts the Principal in
// the context. Every failure is the same 401: the reason is logged, never
// returned.
func (a *api) authed(h func(http.ResponseWriter, *http.Request, Principal)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") {
			a.Log.InfoContext(r.Context(), "token rejected", "reason", "no bearer token", "correlationId", CorrelationID(r.Context()))
			writeError(w, r, http.StatusUnauthorized, codeUnauthenticated, msgUnauthenticated)
			return
		}
		p, err := a.Verifier.Verify(strings.TrimSpace(token))
		if err != nil {
			a.Log.InfoContext(r.Context(), "token rejected", "reason", err.Error(), "correlationId", CorrelationID(r.Context()))
			writeError(w, r, http.StatusUnauthorized, codeUnauthenticated, msgUnauthenticated)
			return
		}
		info(r.Context()).role = p.Role
		h(w, r.WithContext(context.WithValue(r.Context(), keyPrincipal, p)), p)
	})
}
