// Package httpapi is the Orchestrator's internal HTTP API
// (contracts/http.md, "Gateway to Order Orchestrator"). It verifies the JWT
// itself, maps errors to the contract's status codes and error body, and
// stays thin: the decisions live in internal/intake, internal/order and
// internal/store.
package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/cancel"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/intake"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/reconciler"
)

// ExceptionLister lists orders that need a human (GET /admin/exceptions).
type ExceptionLister interface {
	ListExceptions(ctx context.Context, limit int) ([]store.ExceptionItem, error)
}

// Reconciler runs payment reconciliation for one order (POST /admin/orders/{id}/reconcile).
type Reconciler interface {
	ReconcileOrder(ctx context.Context, orderID string) (reconciler.Result, error)
}

// OrderCreator is the intake use case.
type OrderCreator interface {
	CreateOrder(ctx context.Context, req intake.Request) (store.CreateResult, error)
}

// OrderReader reads orders with owner scoping ("" = any owner).
type OrderReader interface {
	GetOrder(ctx context.Context, id, ownerID string) (store.OrderRecord, error)
	GetHistory(ctx context.Context, id, ownerID string) ([]store.HistoryRow, error)
}

// OrderCanceller runs the cancel use case (internal/cancel).
type OrderCanceller interface {
	Cancel(ctx context.Context, id, ownerID string, reason order.StatusReason, cause store.Cause) (cancel.Result, error)
}

// Deps are the handler's collaborators, wired in cmd/orchestrator.
type Deps struct {
	Creator   OrderCreator
	Reader    OrderReader
	Canceller OrderCanceller
	Verifier  *Verifier
	// Callbacks serves POST /internal/payment-callbacks (internal/callback): the
	// adapter's HMAC-signed callback. It is not behind the JWT check: the HMAC is
	// its authentication (rule 12). nil leaves the route unregistered (404).
	Callbacks http.Handler
	// Reconciler serves POST /admin/orders/{id}/reconcile (Task 22). nil: 404.
	Reconciler Reconciler
	// Exceptions serves GET /admin/exceptions (Task 23). nil: 404.
	Exceptions ExceptionLister
	// Ready reports whether dependencies (the database) are reachable.
	Ready func(ctx context.Context) error
	Log   *slog.Logger
	// RequestTimeout bounds the work of one request (default 5s). It is
	// above the gateway's 3s client timeout so the gateway gives up first.
	RequestTimeout time.Duration
}

// New returns the API handler with all middleware applied.
func New(d Deps) http.Handler {
	if d.RequestTimeout == 0 {
		d.RequestTimeout = 5 * time.Second
	}
	a := &api{Deps: d}

	mux := http.NewServeMux()
	a.mux = mux
	mux.HandleFunc("GET /healthz", a.healthz)
	mux.HandleFunc("GET /readyz", a.readyz)

	mux.Handle("POST /orders", a.authed(a.createOrder))
	mux.Handle("GET /orders/{id}", a.authed(a.getOrder))
	mux.Handle("GET /orders/{id}/history", a.authed(a.getHistory))
	mux.Handle("POST /orders/{id}/cancel", a.authed(a.cancelOrder))
	if d.Exceptions != nil {
		mux.Handle("GET /admin/exceptions", a.authed(a.listExceptions))
	}
	if d.Reconciler != nil {
		mux.Handle("POST /admin/orders/{id}/reconcile", a.authed(a.reconcileOrder))
	}
	if d.Callbacks != nil {
		mux.Handle("POST /internal/payment-callbacks", d.Callbacks)
	}

	// Everything else, including a known path with the wrong method, is a
	// contract-shaped 404 (405 is not in the contract's status list).
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusNotFound, codeNotFound, "no such route")
	})

	return a.withCorrelation(a.withRequestLog(a.withRecover(a.withTimeout(canonicalPathsOnly(mux)))))
}

// canonicalPathsOnly answers 404 for a path that is not already clean ("//", "/./",
// "/../", a trailing slash). Without it ServeMux redirects such a path with a 307, an
// HTML body and a Location header, before any authentication: a status the contract
// does not have, and "/orders/x/../../admin/exceptions" became a redirect to an admin
// route (Task 25, attack A4d).
func canonicalPathsOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if p != "/" && (p == "" || path.Clean(p) != p) {
			writeError(w, r, http.StatusNotFound, codeNotFound, "no such route")
			return
		}
		next.ServeHTTP(w, r)
	})
}

type api struct {
	Deps
	mux *http.ServeMux // for the route template of the request metrics
}

// routeOf is the matched route TEMPLATE ("/orders/{id}"), never the concrete path, so
// the metrics label stays low-cardinality. Unmatched paths share one value.
func (a *api) routeOf(r *http.Request) string {
	_, pattern := a.mux.Handler(r)
	if _, p, ok := strings.Cut(pattern, " "); ok {
		pattern = p
	}
	if pattern == "" || pattern == "/" {
		return "unmatched"
	}
	return pattern
}
