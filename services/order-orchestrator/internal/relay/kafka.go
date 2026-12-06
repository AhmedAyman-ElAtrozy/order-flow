package relay

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaPublisher is the relay's producer (franz-go, ADR-020).
type KafkaPublisher struct {
	cl          *kgo.Client
	sendTimeout time.Duration
	// produce hands one record to the client and calls promise when the broker acked or the
	// client gave up (cl.Produce; replaced in tests by a producer that never completes).
	produce func(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
}

// DefaultSendTimeout bounds one publish, the same as RecordDeliveryTimeout.
const DefaultSendTimeout = 30 * time.Second

// NewKafkaPublisher creates a producer with:
//   - acks=all: the broker acks only after all in-sync replicas have the record;
//   - idempotent writes (franz-go's default, which requires acks=all): broker
//     retries never duplicate or reorder records within a partition;
//   - murmur2 key partitioning, the same as the Java client, so orderId always
//     maps to the partition any Kafka client would pick;
//   - no linger: the relay sends one record at a time and waits for its ack.
func NewKafkaPublisher(brokers []string, clientID string) (*KafkaPublisher, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(clientID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ProducerLinger(0),
		kgo.ProduceRequestTimeout(10*time.Second),
		kgo.RecordDeliveryTimeout(30*time.Second),
		kgo.DialTimeout(5*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return &KafkaPublisher{cl: cl, sendTimeout: DefaultSendTimeout, produce: cl.Produce}, nil
}

// Publish sends one record and waits for the broker's ack, at most sendTimeout.
//
// With every broker down franz-go neither enforces RecordDeliveryTimeout nor fails a buffered
// record when its context ends, so ProduceSync blocked for the whole outage (Task 27: 52 s in
// the live run, with no log line and no publish error counted). Publish therefore waits for the
// ack OR the deadline itself and returns context.DeadlineExceeded at the deadline. The row stays
// unpublished and the relay sends it again on its next pass. The abandoned record may still
// reach the broker later, ahead of the retry in the same partition, so the order is kept and
// the extra copy is dropped by the consumers' inbox (eventId, rule 3).
func (p *KafkaPublisher) Publish(ctx context.Context, topic string, key, value []byte) error {
	ctx, cancel := context.WithTimeout(ctx, p.sendTimeout)
	defer cancel()
	done := make(chan error, 1) // buffered: a late promise never blocks the client
	p.produce(ctx, &kgo.Record{Topic: topic, Key: key, Value: value}, func(_ *kgo.Record, err error) { done <- err })
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("produce to %s: %w", topic, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("produce to %s: no ack within %v: %w", topic, p.sendTimeout, ctx.Err())
	}
}

// Ping checks that at least one broker answers.
func (p *KafkaPublisher) Ping(ctx context.Context) error { return p.cl.Ping(ctx) }

// Close flushes nothing (every send is synchronous) and closes connections.
func (p *KafkaPublisher) Close() { p.cl.Close() }
