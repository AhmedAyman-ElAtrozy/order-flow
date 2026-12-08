package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCheckIsZeroOnlyFor2xx(t *testing.T) {
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer ok.Close()
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	defer down.Close()

	if got := check(ok.URL); got != 0 {
		t.Errorf("200 -> %d, want 0", got)
	}
	if got := check(down.URL); got != 1 {
		t.Errorf("503 -> %d, want 1", got)
	}
	if got := check("http://127.0.0.1:1/readyz"); got != 1 {
		t.Errorf("nothing listening -> %d, want 1", got)
	}
}
