package callback_test

// POST /internal/payment-callbacks through the real API mux, against the real
// orders schema. Every rejected request is checked to change NOTHING.

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/callback"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/events/contracttest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/httpapi"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

const secret = "callback-test-secret-0123456789abcdef"

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

type env struct {
	pool     *pgxpool.Pool
	st       *store.Store
	customer string
	url      string
	logs     *syncBuf
}

func setup(t *testing.T) *env {
	t.Helper()
	p := storetest.Pool(t)
	st := store.New(p)
	logs := &syncBuf{}
	log := slog.New(slog.NewJSONHandler(logs, nil))
	h := callback.New(secret, st, log, httpapi.CorrelationID, store.IsUnavailable)
	srv := httptest.NewServer(httpapi.New(httpapi.Deps{Callbacks: h, Log: log}))
	t.Cleanup(srv.Close)
	return &env{pool: p, st: st, customer: storetest.NewCustomer(t, p), url: srv.URL + "/internal/payment-callbacks", logs: logs}
}

// paymentOrder returns an order in PAYMENT_PENDING (or PAYMENT_UNKNOWN) with its
// attempt, built through the real store paths (InitiateNext, ApplyPaymentAnswer).
func (e *env) paymentOrder(t *testing.T, unknown bool) (orderID, attemptID, corr string) {
	t.Helper()
	ctx := context.Background()
	var h [32]byte
	copy(h[:], uuid.NewString())
	corr = uuid.NewString()
	res, err := e.st.CreateOrder(ctx, store.NewOrder{
		ID: uuid.NewString(), CustomerID: e.customer, IdempotencyKey: "k-" + uuid.NewString()[:12], RequestHash: h,
		CorrelationID: corr, Items: []store.Item{{SKU: "SKU-CB-1", Quantity: 1, UnitPriceMinor: 1000}}, TotalMinor: 1000, Currency: "EGP",
	})
	if err != nil {
		t.Fatal(err)
	}
	o := res.Order.Domain()
	out, _ := order.Transition(o, order.InventoryReserved{})
	if err := e.st.ApplyTransition(ctx, o, out, store.Cause{CorrelationID: corr, CausationID: uuid.NewString()}); err != nil {
		t.Fatal(err)
	}
	timing := store.PaymentTiming{ResumeAfter: time.Hour, PendingCheckAfter: time.Hour, UnknownCheckAfter: time.Hour}
	a, err := e.st.InitiateNext(ctx, e.customer, timing)
	if err != nil {
		t.Fatal(err)
	}
	ans := store.PaymentAnswer{Kind: store.AnswerPending}
	if unknown {
		ans = store.PaymentAnswer{Kind: store.AnswerUnknown, LastError: "test: timeout"}
	}
	if _, err := e.st.ApplyPaymentAnswer(ctx, a.AttemptID, ans, timing); err != nil {
		t.Fatal(err)
	}
	return o.ID, a.AttemptID, corr
}

func cbBody(event, attempt, orderID, status string) []byte {
	return []byte(fmt.Sprintf(`{"providerEventId":%q,"attemptId":%q,"orderId":%q,"status":%q,"occurredAt":"2026-12-05T10:15:36.500Z"}`,
		event, attempt, orderID, status))
}

func sign(key, ts string, raw []byte) string {
	m := hmac.New(sha256.New, []byte(key))
	m.Write([]byte(ts + "."))
	m.Write(raw)
	return hex.EncodeToString(m.Sum(nil))
}

func now() string { return strconv.FormatInt(time.Now().Unix(), 10) }

type reply struct {
	status int
	body   map[string]string
}

func (e *env) post(t *testing.T, raw []byte, headers map[string]string) reply {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, e.url, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var m map[string]string
	_ = json.Unmarshal(b, &m)
	return reply{status: resp.StatusCode, body: m}
}

// signed posts raw with a valid timestamp and signature.
func (e *env) signed(t *testing.T, raw []byte) reply {
	ts := now()
	return e.post(t, raw, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": sign(secret, ts, raw)})
}

type snap struct {
	Order, Reason, Attempt, Alert string
	Inbox, Confirmed, Cancelled   int
	PaymentRows                   int
}

func (e *env) snapshot(t *testing.T, orderID string) snap {
	t.Helper()
	var s snap
	var reason, alert *string
	err := e.pool.QueryRow(context.Background(), `
		SELECT o.status, o.status_reason, p.status, p.alert,
		       (SELECT count(*) FROM callback_inbox WHERE order_id = o.id),
		       (SELECT count(*) FROM outbox WHERE msg_key = o.id::text AND event_type = 'OrderConfirmed'),
		       (SELECT count(*) FROM outbox WHERE msg_key = o.id::text AND event_type = 'OrderCancelled'),
		       (SELECT count(*) FROM order_history WHERE order_id = o.id AND "trigger" IN ('PaymentConfirmed', 'PaymentFailed'))
		FROM orders o JOIN payment_attempts p ON p.order_id = o.id WHERE o.id = $1`, orderID).
		Scan(&s.Order, &reason, &s.Attempt, &alert, &s.Inbox, &s.Confirmed, &s.Cancelled, &s.PaymentRows)
	if err != nil {
		t.Fatal(err)
	}
	if reason != nil {
		s.Reason = *reason
	}
	if alert != nil {
		s.Alert = *alert
	}
	return s
}

func TestValidCallbackSettlesPendingAndUnknownOrders(t *testing.T) {
	for _, tc := range []struct {
		name, status, wantOrder, wantReason string
		unknown                             bool
		confirmed, cancelled                int
	}{
		{"CONFIRMED from PAYMENT_PENDING", "CONFIRMED", "CONFIRMED", "", false, 1, 0},
		{"CONFIRMED from PAYMENT_UNKNOWN", "CONFIRMED", "CONFIRMED", "", true, 1, 0},
		{"FAILED from PAYMENT_PENDING", "FAILED", "CANCELLED", "PAYMENT_FAILED", false, 0, 1},
		{"FAILED from PAYMENT_UNKNOWN", "FAILED", "CANCELLED", "PAYMENT_FAILED", true, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := setup(t)
			orderID, attempt, corr := e.paymentOrder(t, tc.unknown)
			event := uuid.NewString()
			r := e.signed(t, cbBody(event, attempt, orderID, tc.status))
			if r.status != 200 || r.body["result"] != "APPLIED" || r.body["providerEventId"] != event {
				t.Fatalf("reply %+v", r)
			}
			s := e.snapshot(t, orderID)
			if s.Order != tc.wantOrder || s.Reason != tc.wantReason || s.Attempt != tc.status || s.Inbox != 1 ||
				s.Confirmed != tc.confirmed || s.Cancelled != tc.cancelled || s.PaymentRows != 1 {
				t.Fatalf("state %+v", s)
			}
			// The event continues the order's flow and is caused by the callback.
			var payload string
			_ = e.pool.QueryRow(context.Background(), `SELECT payload::text FROM outbox WHERE msg_key = $1 AND event_type <> 'OrderCreated'`, orderID).Scan(&payload)
			contracttest.Validate(t, []byte(payload))
			var env struct{ CorrelationID, CausationID string }
			_ = json.Unmarshal([]byte(payload), &env)
			if env.CorrelationID != corr || env.CausationID != event {
				t.Errorf("correlation %s causation %s, want %s / %s", env.CorrelationID, env.CausationID, corr, event)
			}
		})
	}
}

// Every one of these is 401 and changes nothing at all.
func TestUnverifiedCallbacksAre401AndChangeNothing(t *testing.T) {
	e := setup(t)
	orderID, attempt, _ := e.paymentOrder(t, false)
	raw := cbBody(uuid.NewString(), attempt, orderID, "CONFIRMED")
	ts := now()
	good := sign(secret, ts, raw)
	var reordered map[string]any
	_ = json.Unmarshal(raw, &reordered)
	reBytes, _ := json.Marshal(reordered) // Go sorts keys: same JSON value, different bytes
	spaced := bytes.ReplaceAll(raw, []byte(`":`), []byte(`": `))
	old := strconv.FormatInt(time.Now().Add(-6*time.Minute).Unix(), 10)
	future := strconv.FormatInt(time.Now().Add(6*time.Minute).Unix(), 10)

	cases := []struct {
		name    string
		body    []byte
		headers map[string]string
	}{
		{"forged: signed with another secret", raw, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": sign("another-secret-another-secret-xx", ts, raw)}},
		{"signature over a re-serialized body (keys reordered)", reBytes, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": good}},
		{"signature over a re-serialized body (extra whitespace)", spaced, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": good}},
		{"missing timestamp", raw, map[string]string{"X-OF-Signature": good}},
		{"malformed timestamp (letters)", raw, map[string]string{"X-OF-Timestamp": "abc", "X-OF-Signature": sign(secret, "abc", raw)}},
		{"malformed timestamp (fractional)", raw, map[string]string{"X-OF-Timestamp": ts + ".5", "X-OF-Signature": sign(secret, ts+".5", raw)}},
		{"malformed timestamp (milliseconds)", raw, map[string]string{"X-OF-Timestamp": ts + "000", "X-OF-Signature": sign(secret, ts+"000", raw)}},
		{"timestamp 6 minutes old (correctly signed)", raw, map[string]string{"X-OF-Timestamp": old, "X-OF-Signature": sign(secret, old, raw)}},
		{"timestamp 6 minutes in the future (correctly signed)", raw, map[string]string{"X-OF-Timestamp": future, "X-OF-Signature": sign(secret, future, raw)}},
		{"missing signature", raw, map[string]string{"X-OF-Timestamp": ts}},
		{"signature not hex", raw, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": "zz" + good[2:]}},
		{"signature truncated", raw, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": good[:40]}},
		{"signature for another timestamp", raw, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": sign(secret, old, raw)}},
	}
	before := e.snapshot(t, orderID)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := e.post(t, c.body, c.headers)
			if r.status != 401 || r.body["error"] != "UNAUTHENTICATED" {
				t.Fatalf("reply %+v", r)
			}
		})
	}
	if after := e.snapshot(t, orderID); after != before {
		t.Fatalf("a rejected callback changed something:\nbefore %+v\nafter  %+v", before, after)
	}
}

// The signature is checked FIRST, on the raw bytes: invalid JSON with a valid
// signature is 400, the same invalid JSON with a bad signature is 401.
func TestSignatureIsCheckedBeforeParsing(t *testing.T) {
	e := setup(t)
	orderID, attempt, _ := e.paymentOrder(t, false)
	broken := []byte(`{"providerEventId": not json`)
	ts := now()
	if r := e.post(t, broken, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": sign(secret, ts, broken)}); r.status != 400 {
		t.Errorf("invalid JSON, valid signature: %d, want 400", r.status)
	}
	if r := e.post(t, broken, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": sign("wrong-secret-wrong-secret-wrong!", ts, broken)}); r.status != 401 {
		t.Errorf("invalid JSON, bad signature: %d, want 401", r.status)
	}
	ev := uuid.NewString()
	invalid := map[string][]byte{
		"unknown status":     cbBody(ev, attempt, orderID, "MAYBE"),
		"non-UUID attempt":   cbBody(ev, "abc", orderID, "CONFIRMED"),
		"uppercase UUID":     cbBody(strings.ToUpper(ev), attempt, orderID, "CONFIRMED"),
		"unknown field":      []byte(fmt.Sprintf(`{"providerEventId":%q,"attemptId":%q,"orderId":%q,"status":"CONFIRMED","occurredAt":"2026-12-05T10:15:36.500Z","x":1}`, ev, attempt, orderID)),
		"missing occurredAt": []byte(fmt.Sprintf(`{"providerEventId":%q,"attemptId":%q,"orderId":%q,"status":"CONFIRMED"}`, ev, attempt, orderID)),
		"occurredAt not UTC": []byte(fmt.Sprintf(`{"providerEventId":%q,"attemptId":%q,"orderId":%q,"status":"CONFIRMED","occurredAt":"2026-12-05T10:15:36+02:00"}`, ev, attempt, orderID)),
		"trailing data":      append(cbBody(ev, attempt, orderID, "CONFIRMED"), []byte(`{}`)...),
	}
	before := e.snapshot(t, orderID)
	for name, raw := range invalid {
		if r := e.signed(t, raw); r.status != 400 || r.body["error"] != "VALIDATION_FAILED" {
			t.Errorf("%s: %+v, want 400", name, r)
		}
	}
	if after := e.snapshot(t, orderID); after != before {
		t.Fatalf("an invalid callback changed something: %+v -> %+v", before, after)
	}
}

func TestBodyOver64KiBIs400(t *testing.T) {
	e := setup(t)
	raw := append([]byte(`{"pad":"`), bytes.Repeat([]byte("x"), callback.MaxBody)...)
	raw = append(raw, []byte(`"}`)...)
	if r := e.signed(t, raw); r.status != 400 {
		t.Fatalf("status %d", r.status)
	}
}

// The same providerEventId 20 times, sequentially and concurrently: exactly one
// transition and one event; every answer is 200.
func TestSameProviderEventTwentyTimesTransitionsOnce(t *testing.T) {
	e := setup(t)
	t.Run("sequential", func(t *testing.T) {
		orderID, attempt, _ := e.paymentOrder(t, false)
		raw := cbBody(uuid.NewString(), attempt, orderID, "CONFIRMED")
		results := map[string]int{}
		for i := 0; i < 20; i++ {
			r := e.signed(t, raw)
			if r.status != 200 {
				t.Fatalf("delivery %d: %+v", i, r)
			}
			results[r.body["result"]]++
		}
		if results["APPLIED"] != 1 || results["DUPLICATE"] != 19 {
			t.Errorf("results %v", results)
		}
		if s := e.snapshot(t, orderID); s.Order != "CONFIRMED" || s.Confirmed != 1 || s.PaymentRows != 1 || s.Inbox != 1 {
			t.Errorf("state %+v", s)
		}
	})
	t.Run("concurrent", func(t *testing.T) {
		orderID, attempt, _ := e.paymentOrder(t, true)
		raw := cbBody(uuid.NewString(), attempt, orderID, "FAILED")
		var mu sync.Mutex
		results := map[string]int{}
		var wg sync.WaitGroup
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := e.signed(t, raw)
				mu.Lock()
				results[fmt.Sprintf("%d %s", r.status, r.body["result"])]++
				mu.Unlock()
			}()
		}
		wg.Wait()
		if results["200 APPLIED"] != 1 || results["200 DUPLICATE"] != 19 {
			t.Errorf("results %v", results)
		}
		if s := e.snapshot(t, orderID); s.Order != "CANCELLED" || s.Cancelled != 1 || s.PaymentRows != 1 || s.Inbox != 1 {
			t.Errorf("state %+v", s)
		}
	})
}

func TestUnknownAttemptOrOrderMismatchIs400AndStoresNothing(t *testing.T) {
	e := setup(t)
	orderID, attempt, _ := e.paymentOrder(t, false)
	ghost := uuid.NewString()
	if r := e.signed(t, cbBody(ghost, uuid.NewString(), orderID, "CONFIRMED")); r.status != 400 {
		t.Errorf("unknown attempt: %+v", r)
	}
	mismatch := uuid.NewString()
	if r := e.signed(t, cbBody(mismatch, attempt, uuid.NewString(), "CONFIRMED")); r.status != 400 {
		t.Errorf("order mismatch: %+v", r)
	}
	var n int
	_ = e.pool.QueryRow(context.Background(), `SELECT count(*) FROM callback_inbox WHERE provider_event_id IN ($1, $2)`, ghost, mismatch).Scan(&n)
	if n != 0 {
		t.Errorf("rejected callbacks left %d inbox rows", n)
	}
	if s := e.snapshot(t, orderID); s.Order != "PAYMENT_PENDING" {
		t.Errorf("state %+v", s)
	}
	if !strings.Contains(e.logs.String(), `"level":"ERROR"`) {
		t.Error("an unknown attempt and a mismatch must be logged at ERROR")
	}
}

// After a final outcome: the same outcome again (new providerEventId) is stale;
// the opposite outcome is a contradiction. Neither flips anything.
func TestStaleAndContradictingCallbacksNeverFlipAFinalOutcome(t *testing.T) {
	e := setup(t)
	orderID, attempt, _ := e.paymentOrder(t, false)
	if r := e.signed(t, cbBody(uuid.NewString(), attempt, orderID, "CONFIRMED")); r.body["result"] != "APPLIED" {
		t.Fatalf("first: %+v", r)
	}
	stale := e.signed(t, cbBody(uuid.NewString(), attempt, orderID, "CONFIRMED"))
	if stale.status != 200 || stale.body["result"] != "IGNORED" {
		t.Errorf("stale: %+v", stale)
	}
	contra := e.signed(t, cbBody(uuid.NewString(), attempt, orderID, "FAILED"))
	if contra.status != 200 || contra.body["result"] != "IGNORED" {
		t.Errorf("contradiction: %+v", contra)
	}
	s := e.snapshot(t, orderID)
	if s.Order != "CONFIRMED" || s.Attempt != "CONFIRMED" || s.Confirmed != 1 || s.Cancelled != 0 || s.PaymentRows != 1 ||
		s.Alert != "CALLBACK_CONTRADICTION" || s.Inbox != 3 {
		t.Fatalf("state %+v", s)
	}
	logs := e.logs.String()
	if !strings.Contains(logs, `"level":"ERROR"`) || !strings.Contains(logs, `"stored":"CONFIRMED"`) || !strings.Contains(logs, `"received":"FAILED"`) {
		t.Errorf("the contradiction must be logged at ERROR with both outcomes:\n%s", logs)
	}
	if !strings.Contains(logs, "stale callback") {
		t.Error("the stale callback must be logged (WARN)")
	}
}

func TestLogsNeverContainTheSignatureOrARejectedBody(t *testing.T) {
	e := setup(t)
	orderID, attempt, _ := e.paymentOrder(t, false)
	marker := uuid.NewString()
	raw := cbBody(marker, attempt, orderID, "CONFIRMED")
	ts := now()
	forged := sign("another-secret-another-secret-xx", ts, raw)
	e.post(t, raw, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": forged})
	okEvent := uuid.NewString()
	okRaw := cbBody(okEvent, attempt, orderID, "CONFIRMED")
	okSig := sign(secret, ts, okRaw)
	e.post(t, okRaw, map[string]string{"X-OF-Timestamp": ts, "X-OF-Signature": okSig})
	logs := e.logs.String()
	for _, secretish := range []string{forged, okSig, secret, marker} {
		if strings.Contains(logs, secretish) {
			t.Errorf("logs contain %q (a signature, the secret, or a rejected body's content)", secretish)
		}
	}
	if !strings.Contains(logs, okEvent) {
		t.Error("an applied callback should be logged with its providerEventId")
	}
}
