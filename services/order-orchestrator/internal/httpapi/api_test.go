package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/cancel"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/intake"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
	"github.com/google/uuid"
)

// syncBuffer collects JSON log lines from concurrent handlers.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) lines(t *testing.T) []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(s.b.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("log line is not JSON: %q", l)
		}
		out = append(out, m)
	}
	return out
}

type env struct {
	t     *testing.T
	h     http.Handler
	logs  *syncBuffer
	store *store.Store
}

// newEnv wires the real intake and store on the compose Postgres.
func newEnv(t *testing.T) *env {
	pool := storetest.Pool(t)
	st := store.New(pool)
	logs := &syncBuffer{}
	k, _ := keys(t)
	v := NewVerifier(&k.PublicKey, "orderflow-api-identity", "orderflow", 30*time.Second)
	h := New(Deps{
		Creator:   intake.New(st),
		Reader:    st,
		Canceller: cancel.New(st),
		Verifier:  v,
		Ready:     pool.Ping,
		Log:       slog.New(slog.NewJSONHandler(logs, nil)),
	})
	return &env{t: t, h: h, logs: logs, store: st}
}

// customer registers cleanup for a fresh customer and returns its token.
func (e *env) customer() (id, token string) {
	id = storetest.NewCustomer(e.t, storetest.Pool(e.t))
	return id, tokenFor(e.t, id, RoleCustomer)
}

func tokenFor(t *testing.T, sub string, role Role) string {
	k, _ := keys(t)
	now := time.Now()
	return signRS256(k, map[string]string{"alg": "RS256", "typ": "JWT"}, map[string]any{
		"sub": sub, "role": string(role), "iss": "orderflow-api-identity", "aud": "orderflow",
		"iat": now.Unix(), "exp": now.Add(15 * time.Minute).Unix(),
	})
}

type resp struct {
	status int
	header http.Header
	body   string
}

func (r resp) errBody(t *testing.T) errorBody {
	t.Helper()
	var b errorBody
	dec := json.NewDecoder(strings.NewReader(r.body))
	dec.DisallowUnknownFields() // exactly { error, message, correlationId }
	if err := dec.Decode(&b); err != nil {
		t.Fatalf("error body %q: %v", r.body, err)
	}
	if b.Error == "" || b.Message == "" || b.CorrelationID != r.header.Get(HeaderCorrelationID) {
		t.Fatalf("error body %+v, header correlation %q", b, r.header.Get(HeaderCorrelationID))
	}
	return b
}

func (e *env) do(method, path, token string, headers map[string]string, body string) resp {
	e.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	return resp{status: rec.Code, header: rec.Header(), body: rec.Body.String()}
}

const orderBody = `{"items":[{"sku":"SKU-KEYBOARD-01","quantity":2,"unitPriceMinor":125000},{"sku":"SKU-MOUSE-02","quantity":1,"unitPriceMinor":45000}],"currency":"EGP"}`

func key() map[string]string { return map[string]string{"Idempotency-Key": "k-" + uuid.NewString()} }

func TestMissingOrInvalidTokenIs401(t *testing.T) {
	e := newEnv(t)
	k, other := keys(t)
	expired := signRS256(k, map[string]string{"alg": "RS256"}, map[string]any{
		"sub": uuid.NewString(), "role": "customer", "iss": "orderflow-api-identity", "aud": "orderflow",
		"exp": time.Now().Add(-time.Hour).Unix(),
	})
	forged := signRS256(other, map[string]string{"alg": "RS256"}, map[string]any{
		"sub": uuid.NewString(), "role": "customer", "iss": "orderflow-api-identity", "aud": "orderflow",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	cases := map[string]map[string]string{
		"no header":      nil,
		"basic scheme":   {"Authorization": "Basic YWxpY2U6eA=="},
		"bearer garbage": {"Authorization": "Bearer not.a.jwt"},
		"expired":        {"Authorization": "Bearer " + expired},
		"forged":         {"Authorization": "Bearer " + forged},
	}
	for name, h := range cases {
		for _, route := range []struct{ method, path, body string }{
			{"POST", "/orders", orderBody},
			{"GET", "/orders/" + uuid.NewString(), ""},
			{"GET", "/orders/" + uuid.NewString() + "/history", ""},
			{"POST", "/orders/" + uuid.NewString() + "/cancel", ""},
		} {
			t.Run(name+" "+route.method+" "+route.path[:7], func(t *testing.T) {
				hdr := key()
				for k, v := range h {
					hdr[k] = v
				}
				r := e.do(route.method, route.path, "", hdr, route.body)
				if r.status != http.StatusUnauthorized || r.errBody(t).Error != "UNAUTHENTICATED" {
					t.Fatalf("got %d %s", r.status, r.body)
				}
			})
		}
	}
}

// Task 25 (attack F3d): a missing header, a wrong scheme and every kind of bad token
// must give the SAME 401 body, so a caller cannot tell which check failed.
func TestEvery401BodyIsIdentical(t *testing.T) {
	e := newEnv(t)
	k, other := keys(t)
	forged := signRS256(other, map[string]string{"alg": "RS256"}, map[string]any{
		"sub": uuid.NewString(), "role": "customer", "iss": "orderflow-api-identity", "aud": "orderflow",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	expired := signRS256(k, map[string]string{"alg": "RS256"}, map[string]any{
		"sub": uuid.NewString(), "role": "customer", "iss": "orderflow-api-identity", "aud": "orderflow",
		"exp": time.Now().Add(-time.Hour).Unix(),
	})
	seen := map[string]string{}
	for name, h := range map[string]map[string]string{
		"no header":    nil,
		"basic scheme": {"Authorization": "Basic YWxpY2U6eA=="},
		"no scheme":    {"Authorization": forged},
		"garbage":      {"Authorization": "Bearer not.a.jwt"},
		"forged":       {"Authorization": "Bearer " + forged},
		"expired":      {"Authorization": "Bearer " + expired},
	} {
		r := e.do("GET", "/orders/"+uuid.NewString(), "", h, "")
		b := r.errBody(t)
		seen[b.Error+"|"+b.Message] = name
	}
	if len(seen) != 1 {
		t.Fatalf("401 bodies differ by cause: %v", seen)
	}
}

// Task 25 (attack A4d): a path that is not canonical (//, /./, /../, trailing dot) is a
// plain 404 before authentication. ServeMux used to answer 307 with a Location header,
// a status the contract does not have.
func TestNonCanonicalPathsAre404NotRedirects(t *testing.T) {
	e := newEnv(t)
	id := uuid.NewString()
	for _, p := range []struct{ m, p string }{
		{"POST", "/orders/" + id + "//cancel"},
		{"GET", "//orders/" + id},
		{"GET", "/orders/./" + id},
		{"GET", "/orders/" + id + "/../../admin/exceptions"},
		{"POST", "/internal//payment-callbacks"},
	} {
		r := e.do(p.m, p.p, "", nil, "")
		if r.status != http.StatusNotFound || r.header.Get("Location") != "" || r.errBody(t).Error != "NOT_FOUND" {
			t.Errorf("%s %s: %d Location=%q %s", p.m, p.p, r.status, r.header.Get("Location"), r.body)
		}
	}
}

func TestIdempotencyKeyMissingOrMalformedIs400(t *testing.T) {
	e := newEnv(t)
	_, tok := e.customer()
	for name, k := range map[string]string{
		"missing":   "",
		"spaces":    "my key",
		"too long":  strings.Repeat("k", 129),
		"bad chars": "key/../1",
	} {
		t.Run(name, func(t *testing.T) {
			h := map[string]string{}
			if k != "" {
				h["Idempotency-Key"] = k
			}
			r := e.do("POST", "/orders", tok, h, orderBody)
			if r.status != http.StatusBadRequest || r.errBody(t).Error != "IDEMPOTENCY_KEY_MISSING" {
				t.Fatalf("got %d %s", r.status, r.body)
			}
		})
	}
}

func TestCreateThenReplayReturnsOriginalResponse(t *testing.T) {
	e := newEnv(t)
	cust, tok := e.customer()
	k := key()

	first := e.do("POST", "/orders", tok, k, orderBody)
	if first.status != http.StatusCreated {
		t.Fatalf("create: %d %s", first.status, first.body)
	}
	var created orderJSON
	if err := json.Unmarshal([]byte(first.body), &created); err != nil {
		t.Fatal(err)
	}
	if created.Status != "PENDING" || created.TotalMinor != 295000 || created.CustomerID != cust ||
		first.header.Get("Location") != "/orders/"+created.OrderID || !strings.HasSuffix(created.CreatedAt, "Z") {
		t.Fatalf("created %+v, Location %q", created, first.header.Get("Location"))
	}

	// Move the order on, then replay: the response must still be the original.
	before, _ := e.store.GetOrder(context.Background(), created.OrderID, cust)
	out, _ := order.Transition(before.Domain(), order.InventoryReserved{})
	if err := e.store.ApplyTransition(context.Background(), before.Domain(), out, store.Cause{CorrelationID: uuid.NewString(), CausationID: uuid.NewString()}); err != nil {
		t.Fatal(err)
	}

	// Same lines in another order: still the same payload (items sorted by SKU).
	reordered := `{"currency":"EGP","items":[{"sku":"SKU-MOUSE-02","quantity":1,"unitPriceMinor":45000},{"sku":"SKU-KEYBOARD-01","quantity":2,"unitPriceMinor":125000}]}`
	for _, body := range []string{orderBody, reordered} {
		again := e.do("POST", "/orders", tok, k, body)
		if again.status != first.status || again.body != first.body || again.header.Get("Location") != first.header.Get("Location") {
			t.Fatalf("replay differs:\n first %d %s\n again %d %s", first.status, first.body, again.status, again.body)
		}
	}
	current := e.do("GET", "/orders/"+created.OrderID, tok, nil, "")
	if !strings.Contains(current.body, `"status":"STOCK_RESERVED"`) {
		t.Fatalf("GET must show the current state: %s", current.body)
	}

	// Same key, different payload.
	conflict := e.do("POST", "/orders", tok, k, strings.Replace(orderBody, `"quantity":2`, `"quantity":3`, 1))
	if conflict.status != http.StatusConflict || conflict.errBody(t).Error != "IDEMPOTENCY_KEY_REUSED" {
		t.Fatalf("conflict: %d %s", conflict.status, conflict.body)
	}
}

func TestAnotherCustomersOrderIs404(t *testing.T) {
	e := newEnv(t)
	_, alice := e.customer()
	_, bob := e.customer()

	r := e.do("POST", "/orders", alice, key(), orderBody)
	var o orderJSON
	json.Unmarshal([]byte(r.body), &o)

	for _, path := range []string{"/orders/" + o.OrderID, "/orders/" + o.OrderID + "/history"} {
		if got := e.do("GET", path, bob, nil, ""); got.status != http.StatusNotFound || got.errBody(t).Error != "NOT_FOUND" {
			t.Errorf("bob %s: %d %s", path, got.status, got.body)
		}
		if got := e.do("GET", path, alice, nil, ""); got.status != http.StatusOK {
			t.Errorf("alice %s: %d %s", path, got.status, got.body)
		}
		for _, role := range []Role{RoleSupport, RoleOpsAdmin} {
			if got := e.do("GET", path, tokenFor(t, uuid.NewString(), role), nil, ""); got.status != http.StatusOK {
				t.Errorf("%s %s: %d", role, path, got.status)
			}
		}
	}
	// An order that does not exist looks exactly like someone else's.
	missing := e.do("GET", "/orders/"+uuid.NewString(), bob, nil, "")
	theirs := e.do("GET", "/orders/"+o.OrderID, bob, nil, "")
	if missing.status != theirs.status || missing.errBody(t).Message != theirs.errBody(t).Message {
		t.Errorf("not-found and not-yours must be indistinguishable: %s vs %s", missing.body, theirs.body)
	}
	if got := e.do("GET", "/orders/not-a-uuid", alice, nil, ""); got.status != http.StatusNotFound {
		t.Errorf("malformed id: %d", got.status)
	}
}

func TestHistory(t *testing.T) {
	e := newEnv(t)
	_, tok := e.customer()
	r := e.do("POST", "/orders", tok, key(), orderBody)
	var o orderJSON
	json.Unmarshal([]byte(r.body), &o)

	h := e.do("GET", "/orders/"+o.OrderID+"/history", tok, nil, "")
	var got historyJSON
	if err := json.Unmarshal([]byte(h.body), &got); err != nil || h.status != 200 {
		t.Fatalf("%d %s", h.status, h.body)
	}
	if len(got.Entries) != 1 || got.Entries[0].Trigger != "OrderCreated" || got.Entries[0].FromStatus != nil ||
		got.Entries[0].ToStatus != "PENDING" || got.OrderID != o.OrderID {
		t.Fatalf("history %+v", got)
	}
}

func TestCreateOrderRules(t *testing.T) {
	e := newEnv(t)
	_, tok := e.customer()
	cases := map[string]struct {
		body string
		ct   string
		want string
	}{
		"unknown field":   {`{"items":[{"sku":"SKU-A1","quantity":1,"unitPriceMinor":1}],"currency":"EGP","customerId":"x"}`, "", "unknown field"},
		"quantity string": {`{"items":[{"sku":"SKU-A1","quantity":"1","unitPriceMinor":1}],"currency":"EGP"}`, "", "quantity"},
		"float quantity":  {`{"items":[{"sku":"SKU-A1","quantity":1.5,"unitPriceMinor":1}],"currency":"EGP"}`, "", "quantity"},
		"duplicate sku":   {`{"items":[{"sku":"SKU-A1","quantity":1,"unitPriceMinor":1},{"sku":"SKU-A1","quantity":1,"unitPriceMinor":1}],"currency":"EGP"}`, "", "duplicates"},
		"no items":        {`{"items":[],"currency":"EGP"}`, "", "items"},
		"bad currency":    {`{"items":[{"sku":"SKU-A1","quantity":1,"unitPriceMinor":1}],"currency":"egp"}`, "", "currency"},
		"not json":        {`{"items":`, "", "not valid JSON"},
		"two objects":     {orderBody + orderBody, "", "single JSON object"},
		"empty body":      {"", "", "required"},
		"text/plain":      {orderBody, "text/plain", "Content-Type"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h := key()
			if c.ct != "" {
				h["Content-Type"] = c.ct
			}
			r := e.do("POST", "/orders", tok, h, c.body)
			b := r.errBody(t)
			if r.status != http.StatusBadRequest || b.Error != "VALIDATION_FAILED" || !strings.Contains(b.Message, c.want) {
				t.Fatalf("got %d %s", r.status, r.body)
			}
		})
	}
	// Roles: only customers create orders.
	for _, role := range []Role{RoleSupport, RoleOpsAdmin} {
		r := e.do("POST", "/orders", tokenFor(t, uuid.NewString(), role), key(), orderBody)
		if r.status != http.StatusForbidden || r.errBody(t).Error != "FORBIDDEN" {
			t.Errorf("%s: %d %s", role, r.status, r.body)
		}
	}
}

func TestCorrelationIDInResponsesAndLogs(t *testing.T) {
	e := newEnv(t)
	_, tok := e.customer()

	cid := uuid.NewString()
	h := key()
	h[HeaderCorrelationID] = cid
	r := e.do("POST", "/orders", tok, h, orderBody)
	if r.header.Get(HeaderCorrelationID) != cid {
		t.Fatalf("response header %q, want %q", r.header.Get(HeaderCorrelationID), cid)
	}
	var o orderJSON
	json.Unmarshal([]byte(r.body), &o)

	var sawRequest, sawCreated bool
	for _, l := range e.logs.lines(t) {
		if l["correlationId"] != cid {
			continue
		}
		switch l["msg"] {
		case "http request":
			sawRequest = l["orderId"] == o.OrderID && l["status"] == float64(201)
		case "order created":
			sawCreated = l["orderId"] == o.OrderID
		}
	}
	if !sawRequest || !sawCreated {
		t.Fatalf("logs must carry correlationId %s and orderId %s:\n%v", cid, o.OrderID, e.logs.lines(t))
	}
	// The history entry stores it too.
	hist, _ := e.store.GetHistory(context.Background(), o.OrderID, "")
	if len(hist) != 1 || hist[0].CorrelationID != cid {
		t.Fatalf("history correlation %+v", hist)
	}

	// Missing or malformed: a new UUID is generated and returned.
	for _, in := range []string{"", "not-a-uuid"} {
		hh := map[string]string{}
		if in != "" {
			hh[HeaderCorrelationID] = in
		}
		got := e.do("GET", "/orders/"+uuid.NewString(), tok, hh, "")
		gen := got.header.Get(HeaderCorrelationID)
		if _, err := uuid.Parse(gen); err != nil || gen == in || got.errBody(t).CorrelationID != gen {
			t.Fatalf("generated correlation id %q for input %q", gen, in)
		}
	}
}

// createVia creates an order through the API and returns its id.
func (e *env) createVia(tok string) string {
	e.t.Helper()
	r := e.do("POST", "/orders", tok, key(), orderBody)
	if r.status != http.StatusCreated {
		e.t.Fatalf("create: %d %s", r.status, r.body)
	}
	var o struct {
		OrderID string `json:"orderId"`
	}
	_ = json.Unmarshal([]byte(r.body), &o)
	return o.OrderID
}

func (e *env) setStatus(id string, s order.Status) {
	e.t.Helper()
	if _, err := storetest.Pool(e.t).Exec(context.Background(), `UPDATE orders SET status = $2 WHERE id = $1`, id, s); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) outboxCancels(id string) int {
	e.t.Helper()
	var n int
	_ = storetest.Pool(e.t).QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE msg_key = $1 AND event_type = 'OrderCancelled'`, id).Scan(&n)
	return n
}

// Task 16: the real cancel replaces the temporary 501 (ADR-019, ADR-033).
func TestCancelFollowsTheContractForEveryStartingState(t *testing.T) {
	e := newEnv(t)
	_, tok := e.customer()

	immediate := []order.Status{order.StatusPending, order.StatusStockReserved}
	for _, s := range immediate {
		id := e.createVia(tok)
		e.setStatus(id, s)
		r := e.do("POST", "/orders/"+id+"/cancel", tok, nil, "")
		var o orderJSON
		_ = json.Unmarshal([]byte(r.body), &o)
		if r.status != http.StatusOK || o.Status != "CANCELLED" || o.StatusReason == nil || *o.StatusReason != "CUSTOMER" {
			t.Fatalf("%s: %d %s", s, r.status, r.body)
		}
		if n := e.outboxCancels(id); n != 1 {
			t.Errorf("%s: %d OrderCancelled rows, want 1", s, n)
		}
		// Repeating it changes nothing more; the contract answers 409 for a CANCELLED order.
		r2 := e.do("POST", "/orders/"+id+"/cancel", tok, nil, "")
		if r2.status != http.StatusConflict || r2.errBody(t).Error != "INVALID_STATE" || e.outboxCancels(id) != 1 {
			t.Errorf("%s repeat: %d %s, events %d", s, r2.status, r2.body, e.outboxCancels(id))
		}
	}

	for _, s := range []order.Status{order.StatusPaymentPending, order.StatusPaymentUnknown} {
		id := e.createVia(tok)
		e.setStatus(id, s)
		for i := 0; i < 2; i++ { // deferred, and a repeat is deferred again
			r := e.do("POST", "/orders/"+id+"/cancel", tok, nil, "")
			want := fmt.Sprintf(`{"orderId":"%s","status":"%s","cancelRequested":true}`, id, s)
			if r.status != http.StatusAccepted || strings.TrimSpace(r.body) != want {
				t.Fatalf("%s #%d: %d %s", s, i+1, r.status, r.body)
			}
		}
		if n := e.outboxCancels(id); n != 0 {
			t.Errorf("%s: deferred cancel wrote %d OrderCancelled", s, n)
		}
		var rows int
		_ = storetest.Pool(t).QueryRow(context.Background(), `SELECT count(*) FROM order_history WHERE order_id = $1 AND "trigger" = 'CancelRequested'`, id).Scan(&rows)
		if rows != 1 {
			t.Errorf("%s: %d CancelRequested history rows, want 1", s, rows)
		}
	}

	for _, s := range []order.Status{order.StatusConfirmed, order.StatusCancelled, order.StatusRejectedOutOfStock} {
		id := e.createVia(tok)
		e.setStatus(id, s)
		r := e.do("POST", "/orders/"+id+"/cancel", tok, nil, "")
		if r.status != http.StatusConflict || r.errBody(t).Error != "INVALID_STATE" {
			t.Fatalf("%s: %d %s", s, r.status, r.body)
		}
	}
}

func TestCancelIsOwnerScopedAndRoleChecked(t *testing.T) {
	e := newEnv(t)
	_, alice := e.customer()
	_, bob := e.customer()
	id := e.createVia(alice)

	if r := e.do("POST", "/orders/"+id+"/cancel", bob, nil, ""); r.status != http.StatusNotFound || r.errBody(t).Error != "NOT_FOUND" {
		t.Fatalf("other customer: %d %s", r.status, r.body)
	}
	if r := e.do("POST", "/orders/"+uuid.NewString()+"/cancel", alice, nil, ""); r.status != http.StatusNotFound {
		t.Fatalf("missing order: %d", r.status)
	}
	if r := e.do("POST", "/orders/not-a-uuid/cancel", alice, nil, ""); r.status != http.StatusNotFound {
		t.Fatalf("bad id: %d", r.status)
	}
	if r := e.do("POST", "/orders/"+id+"/cancel", tokenFor(t, uuid.NewString(), RoleSupport), nil, ""); r.status != http.StatusForbidden {
		t.Fatalf("support: %d", r.status)
	}
	r := e.do("POST", "/orders/"+id+"/cancel", tokenFor(t, uuid.NewString(), RoleOpsAdmin), nil, "")
	var o orderJSON
	_ = json.Unmarshal([]byte(r.body), &o)
	if r.status != http.StatusOK || o.StatusReason == nil || *o.StatusReason != "OPS" {
		t.Fatalf("ops_admin: %d %s", r.status, r.body)
	}
}

func TestHealthAndUnknownRoutes(t *testing.T) {
	e := newEnv(t)
	if r := e.do("GET", "/healthz", "", nil, ""); r.status != 200 {
		t.Errorf("healthz %d", r.status)
	}
	if r := e.do("GET", "/readyz", "", nil, ""); r.status != 200 {
		t.Errorf("readyz %d %s", r.status, r.body)
	}
	for _, p := range []struct{ m, p string }{{"GET", "/nope"}, {"DELETE", "/orders/" + uuid.NewString()}, {"GET", "/orders"}} {
		r := e.do(p.m, p.p, "", nil, "")
		if r.status != http.StatusNotFound || r.errBody(t).Error != "NOT_FOUND" {
			t.Errorf("%s %s: %d %s", p.m, p.p, r.status, r.body)
		}
	}
}

// ---- error mapping without a database ----

type failingCreator struct{ err error }

func (f failingCreator) CreateOrder(context.Context, intake.Request) (store.CreateResult, error) {
	return store.CreateResult{}, f.err
}

type failingReader struct{ err error }

func (f failingReader) GetOrder(context.Context, string, string) (store.OrderRecord, error) {
	return store.OrderRecord{}, f.err
}
func (f failingReader) GetHistory(context.Context, string, string) ([]store.HistoryRow, error) {
	return nil, f.err
}

func TestInternalErrorsNeverLeak(t *testing.T) {
	k, _ := keys(t)
	cases := []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"bug", fmt.Errorf("insert order: ERROR: relation \"orders.secret_table\" does not exist"), 500, "INTERNAL"},
		{"db timeout", fmt.Errorf("get order: %w", context.DeadlineExceeded), 503, "UPSTREAM_UNAVAILABLE"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			logs := &syncBuffer{}
			e := &env{t: t, logs: logs, h: New(Deps{
				Creator:  failingCreator{c.err},
				Reader:   failingReader{c.err},
				Verifier: NewVerifier(&k.PublicKey, "orderflow-api-identity", "orderflow", 30*time.Second),
				Ready:    func(context.Context) error { return errors.New("down") },
				Log:      slog.New(slog.NewJSONHandler(logs, nil)),
			})}
			tok := tokenFor(t, uuid.NewString(), RoleCustomer)
			for _, r := range []resp{
				e.do("POST", "/orders", tok, key(), orderBody),
				e.do("GET", "/orders/"+uuid.NewString(), tok, nil, ""),
			} {
				b := r.errBody(t)
				if r.status != c.status || b.Error != c.code || strings.Contains(r.body, "secret_table") || strings.Contains(r.body, "deadline") {
					t.Fatalf("got %d %s", r.status, r.body)
				}
			}
			if !strings.Contains(logs.b.String(), "secret_table") && c.name == "bug" {
				t.Error("the real error must be in the server log")
			}
			if r := e.do("GET", "/readyz", "", nil, ""); r.status != 503 {
				t.Errorf("readyz with DB down: %d", r.status)
			}
		})
	}
}

// Task 27: the request metric is labelled with the route TEMPLATE, never the path, so an
// order id can never become a label value (unbounded series).
func TestRequestMetricsUseTheRouteTemplate(t *testing.T) {
	e := newEnv(t)
	id := uuid.NewString()
	e.do("GET", "/orders/"+id, "", nil, "")
	e.do("GET", "/orders/"+id+"/history", "", nil, "")
	e.do("GET", "/no/such/"+id, "", nil, "")
	mfs, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	routes := map[string]bool{}
	for _, mf := range mfs {
		if mf.GetName() != "orchestrator_http_requests_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if strings.Contains(l.GetValue(), id) {
					t.Fatalf("label %s=%q contains the order id", l.GetName(), l.GetValue())
				}
				if l.GetName() == "route" {
					routes[l.GetValue()] = true
				}
			}
		}
	}
	for _, want := range []string{"/orders/{id}", "/orders/{id}/history", "unmatched"} {
		if !routes[want] {
			t.Errorf("no series with route=%q (have %v)", want, routes)
		}
	}
}
