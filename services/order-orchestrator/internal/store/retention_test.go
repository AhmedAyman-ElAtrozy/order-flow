package store_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/retention"
)

// The test's rows are backdated ~400 days and pruned with a 399-day horizon, so real dev rows
// (all younger) are never touched by this test.
const ancient = 400 * 24 * time.Hour
const horizon = 399 * 24 * time.Hour

func retOutboxRow(t *testing.T, pool *pgxpool.Pool, st *store.Store) string {
	t.Helper()
	cust := storetest.NewCustomer(t, pool)
	res, err := st.CreateOrder(context.Background(), newOrder(cust, "ret-"+uuid.NewString(), 1))
	if err != nil {
		t.Fatal(err)
	}
	var id string
	if err := pool.QueryRow(context.Background(), `SELECT event_id::text FROM outbox WHERE msg_key = $1`, res.Order.ID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func exists(t *testing.T, pool *pgxpool.Pool, sql, id string) bool {
	t.Helper()
	var ok bool
	if err := pool.QueryRow(context.Background(), `SELECT EXISTS (`+sql+`)`, id).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

// Task 28 (ADR-048): only PUBLISHED, non-quarantined outbox rows older than the horizon are
// deleted; unpublished and quarantined rows survive however old; inbox rows older than the
// horizon go, younger ones stay; the worker works through several small batches.
func TestRetentionDeletesOnlyOldPublishedOutboxRowsAndOldInboxRows(t *testing.T) {
	pool := storetest.Pool(t)
	st := store.New(pool)
	ctx := context.Background()
	old := time.Now().Add(-ancient)

	oldPublished1, oldPublished2, oldPublished3 := retOutboxRow(t, pool, st), retOutboxRow(t, pool, st), retOutboxRow(t, pool, st)
	recentPublished, oldUnpublished, oldQuarantined := retOutboxRow(t, pool, st), retOutboxRow(t, pool, st), retOutboxRow(t, pool, st)
	for _, id := range []string{oldPublished1, oldPublished2, oldPublished3} {
		mustExec(t, pool, 1, `UPDATE outbox SET created_at = $2, published_at = $2 WHERE event_id = $1`, id, old)
	}
	mustExec(t, pool, 1, `UPDATE outbox SET published_at = now() WHERE event_id = $1`, recentPublished)
	mustExec(t, pool, 1, `UPDATE outbox SET created_at = $2 WHERE event_id = $1`, oldUnpublished, old)
	mustExec(t, pool, 1, `UPDATE outbox SET created_at = $2, failure_count = 10, quarantined_at = $2 WHERE event_id = $1`, oldQuarantined, old)
	t.Cleanup(func() {
		pool.Exec(context.Background(), `UPDATE outbox SET published_at = now(), quarantined_at = NULL WHERE event_id = ANY($1)`,
			[]string{oldUnpublished, oldQuarantined}) // never leave rows for the dev relay to send
	})

	oldInbox, recentInbox := uuid.NewString(), uuid.NewString()
	mustExec(t, pool, 2, `INSERT INTO processed_events (event_id, processed_at) VALUES ($1, $2), ($3, now())`, oldInbox, old, recentInbox)
	oldCb, recentCb := uuid.NewString(), uuid.NewString()
	mustExec(t, pool, 2, `INSERT INTO callback_inbox (provider_event_id, attempt_id, order_id, status, result, received_at)
		VALUES ($1, gen_random_uuid(), gen_random_uuid(), 'CONFIRMED', 'APPLIED', $2), ($3, gen_random_uuid(), gen_random_uuid(), 'CONFIRMED', 'APPLIED', now())`,
		oldCb, old, recentCb)
	t.Cleanup(func() {
		pool.Exec(context.Background(), `DELETE FROM processed_events WHERE event_id = ANY($1)`, []string{oldInbox, recentInbox})
		pool.Exec(context.Background(), `DELETE FROM callback_inbox WHERE provider_event_id = ANY($1)`, []string{oldCb, recentCb})
	})

	// Precondition (Task 31 flaky run 3 pruned 0 outbox rows): the three rows must be prunable
	// right before the worker runs; if something else changed them, say what.
	rows, err := pool.Query(ctx, `SELECT event_id::text, published_at, quarantined_at IS NOT NULL FROM outbox WHERE event_id = ANY($1)`,
		[]string{oldPublished1, oldPublished2, oldPublished3})
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		var pub *time.Time
		var q bool
		if err := rows.Scan(&id, &pub, &q); err != nil {
			t.Fatal(err)
		}
		if pub == nil || time.Since(*pub) < horizon || q {
			t.Errorf("precondition: outbox row %s is not prunable before the run: published_at=%v quarantined=%v", id, pub, q)
		}
	}
	rows.Close()
	if t.Failed() {
		t.FailNow()
	}

	w := retention.New(st, retention.Config{Batch: 1, OutboxAfter: horizon, InboxAfter: horizon, TopicRetention: horizon / 2}, nopLog())
	r, err := w.RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if r.Outbox < 3 || r.ProcessedEvents < 1 || r.CallbackInbox < 1 {
		t.Fatalf("pruned %+v, want >= 3 outbox (batches of 1), >= 1 of each inbox", r)
	}
	const outboxSQL = `SELECT 1 FROM outbox WHERE event_id = $1`
	for name, id := range map[string]string{"old published 1": oldPublished1, "old published 2": oldPublished2, "old published 3": oldPublished3} {
		if exists(t, pool, outboxSQL, id) {
			t.Errorf("%s outbox row survived", name)
		}
	}
	for name, id := range map[string]string{"recent published": recentPublished, "old UNPUBLISHED": oldUnpublished, "old QUARANTINED": oldQuarantined} {
		if !exists(t, pool, outboxSQL, id) {
			t.Errorf("%s outbox row was deleted", name)
		}
	}
	if exists(t, pool, `SELECT 1 FROM processed_events WHERE event_id = $1`, oldInbox) || !exists(t, pool, `SELECT 1 FROM processed_events WHERE event_id = $1`, recentInbox) {
		t.Error("processed_events: the old row must go, the recent one stay")
	}
	if exists(t, pool, `SELECT 1 FROM callback_inbox WHERE provider_event_id = $1`, oldCb) || !exists(t, pool, `SELECT 1 FROM callback_inbox WHERE provider_event_id = $1`, recentCb) {
		t.Error("callback_inbox: the old row must go, the recent one stay")
	}
}

func TestRetentionConfigKeepsTheInboxTwiceTheTopicRetention(t *testing.T) {
	week := 7 * 24 * time.Hour
	if err := (retention.Config{Batch: 1, OutboxAfter: week, InboxAfter: 2 * week, TopicRetention: week}).Validate(); err != nil {
		t.Fatalf("2x is allowed: %v", err)
	}
	if err := (retention.Config{Batch: 1, OutboxAfter: week, InboxAfter: 2*week - time.Hour, TopicRetention: week}).Validate(); err == nil {
		t.Fatal("an inbox horizon under 2x the topic retention must be rejected")
	}
}

func nopLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// mustExec runs one setup statement and fails the test unless it changed exactly want rows.
// (Task 31: the setup used to ignore errors, so a flaky run could not say why nothing was pruned.)
func mustExec(t *testing.T, pool *pgxpool.Pool, want int64, sql string, args ...any) {
	t.Helper()
	tag, err := pool.Exec(context.Background(), sql, args...)
	if err != nil || tag.RowsAffected() != want {
		t.Fatalf("setup %q: %d rows, err %v (want %d rows)", sql, tag.RowsAffected(), err, want)
	}
}
