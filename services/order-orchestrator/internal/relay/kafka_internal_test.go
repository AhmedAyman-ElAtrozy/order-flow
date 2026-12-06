package relay

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Task 27 finding: with no broker reachable, franz-go does not enforce RecordDeliveryTimeout
// (the record waits for metadata), so a publish under the relay's long-lived context blocked
// for the whole outage: nothing was logged and orchestrator_relay_publish_errors_total never
// moved. Each publish now has its own deadline and fails, so the relay logs, counts and retries.
func TestPublishFailsWithinItsTimeoutWhenNoBrokerAnswers(t *testing.T) {
	// a port nobody listens on: connections are refused, like a stopped broker
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	p, err := NewKafkaPublisher([]string{addr}, "relay-timeout-test")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	p.sendTimeout = 2 * time.Second

	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- p.Publish(context.Background(), "orderflow.orders.v1", []byte("k"), []byte("{}")) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("publish to an unreachable broker succeeded")
		}
		t.Logf("failed after %v: %v", time.Since(start).Round(time.Millisecond), err)
	case <-time.After(15 * time.Second):
		t.Fatal("publish still blocked after 15s with a 2s send timeout")
	}
}

func TestPublisherDefaultSendTimeout(t *testing.T) {
	p, err := NewKafkaPublisher([]string{"127.0.0.1:9"}, "relay-timeout-default")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if p.sendTimeout != DefaultSendTimeout || DefaultSendTimeout != 30*time.Second {
		t.Fatalf("send timeout %v, want 30s", p.sendTimeout)
	}
}

// The live observability run showed the warm case: the client already knew the broker, Kafka
// stopped, and ProduceSync ignored its context deadline; the row waited 52 s and no publish
// error was counted. This producer behaves the same way: it takes the record and never
// completes it. Publish must still return at its deadline.
func TestPublishReturnsAtItsDeadlineWhenTheRecordIsNeverCompleted(t *testing.T) {
	p := &KafkaPublisher{sendTimeout: 300 * time.Millisecond,
		produce: func(context.Context, *kgo.Record, func(*kgo.Record, error)) {}}
	start := time.Now()
	err := p.Publish(context.Background(), "orderflow.orders.v1", []byte("k"), []byte("{}"))
	took := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if took > 2*time.Second {
		t.Fatalf("Publish returned after %v with a 300ms send timeout", took)
	}
}

// A late promise (the client completes the record after Publish gave up) must not block.
func TestALatePromiseDoesNotBlockTheClient(t *testing.T) {
	late := make(chan func(*kgo.Record, error), 1)
	p := &KafkaPublisher{sendTimeout: 50 * time.Millisecond,
		produce: func(_ context.Context, _ *kgo.Record, promise func(*kgo.Record, error)) { late <- promise }}
	if err := p.Publish(context.Background(), "t", nil, nil); err == nil {
		t.Fatal("want a timeout")
	}
	finished := make(chan struct{})
	go func() { (<-late)(nil, nil); close(finished) }()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("a late promise blocked")
	}
}

func TestPublishReturnsTheBrokerError(t *testing.T) {
	boom := errors.New("NOT_ENOUGH_REPLICAS")
	p := &KafkaPublisher{sendTimeout: time.Second,
		produce: func(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) { promise(r, boom) }}
	if err := p.Publish(context.Background(), "t", nil, nil); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	ok := &KafkaPublisher{sendTimeout: time.Second,
		produce: func(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) { promise(r, nil) }}
	if err := ok.Publish(context.Background(), "t", nil, nil); err != nil {
		t.Fatal(err)
	}
}
