package httpapi

import (
	"errors"
	"net/http"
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
