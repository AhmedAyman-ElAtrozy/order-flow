package httpapi

import (
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/reconciler"
)

type reconcileJSON struct {
	OrderID       string `json:"orderId"`
	Status        string `json:"status"`
	PaymentStatus string `json:"paymentStatus"`
}

// reconcileOrder is POST /admin/orders/{id}/reconcile (contracts/http.md): ops_admin
// only. It runs GET /payments/{attemptId} on the adapter now (never a charge) and
// applies the outcome through the same path as the reconciler worker and callbacks.
func (a *api) reconcileOrder(w http.ResponseWriter, r *http.Request, p Principal) {
	if p.Role != RoleOpsAdmin {
		writeError(w, r, http.StatusForbidden, codeForbidden, "only ops_admin can reconcile")
		return
	}
	id := strings.ToLower(r.PathValue("id"))
	setOrderID(r.Context(), id)
	res, err := a.Reconciler.ReconcileOrder(r.Context(), id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, r, http.StatusNotFound, codeNotFound, "order not found")
		return
	case errors.Is(err, reconciler.ErrNotReconcilable):
		writeError(w, r, http.StatusConflict, codeInvalidState, "the order is not waiting for a payment outcome")
		return
	case errors.Is(err, reconciler.ErrAdapterUnavailable):
		writeError(w, r, http.StatusServiceUnavailable, codeUpstreamUnavailable, "payment provider unavailable")
		return
	case err != nil:
		a.storeError(w, r, err)
		return
	}
	a.Log.InfoContext(r.Context(), "order reconciled by ops", "orderId", id, "correlationId", CorrelationID(r.Context()),
		"status", res.OrderStatus, "paymentStatus", res.PaymentStatus, "by", p.Subject)
	writeJSON(w, http.StatusOK, reconcileJSON{OrderID: id, Status: string(res.OrderStatus), PaymentStatus: res.PaymentStatus})
}

type exceptionsJSON struct {
	Items []exceptionItemJSON `json:"items"`
}

type exceptionItemJSON struct {
	OrderID         string  `json:"orderId"`
	Status          string  `json:"status"`
	CancelRequested bool    `json:"cancelRequested"`
	AttemptID       *string `json:"attemptId"`
	Since           string  `json:"since"`
	Kind            string  `json:"kind"`
}

var limitRE = regexp.MustCompile(`^[0-9]{1,3}$`)

// listExceptions is GET /admin/exceptions (contracts/http.md): support and
// ops_admin; limit 1 to 100, default 50.
func (a *api) listExceptions(w http.ResponseWriter, r *http.Request, p Principal) {
	if p.Role != RoleSupport && p.Role != RoleOpsAdmin {
		writeError(w, r, http.StatusForbidden, codeForbidden, "only support and ops_admin can list exceptions")
		return
	}
	limit := 50
	if q := r.URL.Query(); q.Has("limit") {
		v := q.Get("limit")
		n, err := strconv.Atoi(v)
		if !limitRE.MatchString(v) || err != nil || n < 1 || n > 100 || len(q["limit"]) != 1 {
			writeError(w, r, http.StatusBadRequest, codeValidation, "limit must be an integer between 1 and 100")
			return
		}
		limit = n
	}
	items, err := a.Exceptions.ListExceptions(r.Context(), limit)
	if err != nil {
		a.storeError(w, r, err)
		return
	}
	out := exceptionsJSON{Items: make([]exceptionItemJSON, 0, len(items))}
	for _, it := range items {
		out.Items = append(out.Items, exceptionItemJSON{
			OrderID: it.OrderID, Status: it.Status, CancelRequested: it.CancelRequested,
			AttemptID: nullable(it.AttemptID), Since: timestamp(it.Since), Kind: it.Kind,
		})
	}
	writeJSON(w, http.StatusOK, out)
}
