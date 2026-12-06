package consumer_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/consumer"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
	"github.com/google/uuid"
)

func startConsumerWith(t *testing.T, k *kafka, st consumer.EventStore, mut func(*consumer.Config)) *run {
	t.Helper()
	cfg := consumer.Config{
		Brokers: brokers(), Group: k.group, Topic: k.topic, DLQTopic: k.dlq,
		RetryInitial: 200 * time.Millisecond, RetryMax: 2 * time.Second,
	}
	mut(&cfg)
	c, err := consumer.New(cfg, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &run{done: make(chan error, 1), stop: cancel, c: c}
	go func() { r.done <- c.Run(ctx) }()
	t.Cleanup(func() { r.shutdown() })
	return r
}

// Task 28: a valid envelope whose handler fails PERMANENTLY is tried PermanentMaxAttempts times,
// then goes to the DLQ byte-identical with its headers, and its offset is committed: the records
// behind it on the same partition are processed (the partition is not blocked).
func TestPermanentFailureGoesToTheDLQAfterBoundedRetriesWithoutBlockingThePartition(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	a, b := newPendingOrder(t, p, st), newPendingOrder(t, p, st)
	poisonID, behindID := uuid.NewString(), uuid.NewString()
	cleanupEvents(t, p, poisonID, behindID)

	var calls atomic.Int32
	var mu sync.Mutex
	var at []time.Time
	poisonValue := reserved(poisonID, a)
	poisonOffset := k.send(a, poisonValue)
	last := k.send(b, reserved(behindID, b)) // same partition (0), behind the poison record
	startConsumerWith(t, k, st, func(c *consumer.Config) {
		c.PermanentMaxAttempts = 5
		c.PermanentRetryInitial = 100 * time.Millisecond
		c.FailEvent = func(id string) error {
			if id != poisonID {
				return nil
			}
			calls.Add(1)
			mu.Lock()
			at = append(at, time.Now())
			mu.Unlock()
			return errors.New("handler cannot process this record (test)")
		}
	})

	waitFor(t, "offsets advance past the poison and the record behind it", 30*time.Second, func() bool { return k.committed() == last+1 })
	if got := calls.Load(); got != 5 {
		t.Errorf("permanent attempts = %d, want 5", got)
	}
	mu.Lock()
	gaps := []time.Duration{at[1].Sub(at[0]), at[2].Sub(at[1]), at[3].Sub(at[2]), at[4].Sub(at[3])}
	mu.Unlock()
	for i := 1; i < len(gaps); i++ {
		if gaps[i] <= gaps[i-1] {
			t.Errorf("back-off between permanent attempts does not grow: %v", gaps)
			break
		}
	}
	if s, _ := status(t, p, b); s != "STOCK_RESERVED" {
		t.Errorf("the record behind the poison was not processed: %s", s)
	}
	if s, _ := status(t, p, a); s != "PENDING" {
		t.Errorf("the poison record changed its order: %s", s)
	}
	if inInbox(t, p, poisonID) {
		t.Error("the dead-lettered event wrote an inbox row (a fixed replay would then be dropped)")
	}

	dlq := k.readDLQ(1, 30*time.Second)
	if len(dlq) != 1 {
		t.Fatalf("DLQ has %d records, want 1", len(dlq))
	}
	r := dlq[0]
	if string(r.Key) != a || string(r.Value) != string(poisonValue) {
		t.Errorf("DLQ record is not byte-identical: key %q value %s", r.Key, r.Value)
	}
	hdr := map[string]string{}
	for _, h := range r.Headers {
		hdr[h.Key] = string(h.Value)
	}
	want := map[string]string{
		"x-dlq-reason": "HANDLER_FAILED", "x-dlq-attempts": "5", "x-original-topic": k.topic,
		"x-original-partition": "0", "x-original-offset": itoa(poisonOffset), "x-dlq-consumer": k.group,
	}
	for key, v := range want {
		if hdr[key] != v {
			t.Errorf("header %s = %q, want %q (all: %v)", key, hdr[key], v, hdr)
		}
	}
	if hdr["x-dlq-error"] == "" || len(hdr["x-dlq-error"]) > 300 || hdr["x-dlq-at"] == "" {
		t.Errorf("x-dlq-error / x-dlq-at: %v", hdr)
	}
}

// Task 28: a TRANSIENT failure is never dead-lettered, however many times it repeats.
func TestTransientFailuresAreRetriedForeverAndNeverDeadLettered(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	a := newPendingOrder(t, p, st)
	ea := uuid.NewString()
	cleanupEvents(t, p, ea)

	var mu sync.Mutex
	down := true
	rec := newRecording(st)
	rec.down = func() bool { mu.Lock(); defer mu.Unlock(); return down }
	last := k.send(a, reserved(ea, a))
	startConsumerWith(t, k, rec, func(c *consumer.Config) {
		c.PermanentMaxAttempts = 2 // far fewer than the transient attempts below
		c.RetryInitial = 50 * time.Millisecond
		c.RetryMax = 200 * time.Millisecond
	})

	waitFor(t, "8 failed attempts", 30*time.Second, func() bool { rec.mu.Lock(); defer rec.mu.Unlock(); return len(rec.calls) >= 8 })
	if got := k.committed(); got > last {
		t.Fatalf("offset committed (%d) while the database was down", got)
	}
	if dlq := k.readDLQ(1, 3*time.Second); len(dlq) != 0 {
		t.Fatalf("a transient failure was dead-lettered: %d records", len(dlq))
	}
	mu.Lock()
	down = false
	mu.Unlock()
	waitFor(t, "applied and committed", 30*time.Second, func() bool { return k.committed() == last+1 })
	if s, _ := status(t, p, a); s != "STOCK_RESERVED" {
		t.Errorf("a = %s", s)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
