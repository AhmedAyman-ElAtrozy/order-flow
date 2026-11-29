package httpapi

import (
	"context"
	"net/http"
	"time"
)

// healthz is liveness: the process is up and serving. It checks nothing
// else, so a database outage never gets a healthy process restarted.
func (a *api) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readyz is readiness: send traffic only when the database answers.
func (a *api) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if a.Ready != nil {
		if err := a.Ready(ctx); err != nil {
			a.Log.WarnContext(r.Context(), "not ready", "err", err, "correlationId", CorrelationID(r.Context()))
			writeError(w, r, http.StatusServiceUnavailable, codeUpstreamUnavailable, "database unavailable")
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}
