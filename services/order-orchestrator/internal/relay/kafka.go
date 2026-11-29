package relay

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaPublisher is the relay's producer (franz-go, ADR-020).
type KafkaPublisher struct {
	cl *kgo.Client
}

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
	return &KafkaPublisher{cl: cl}, nil
}

// Publish sends one record and waits for the broker's ack.
func (p *KafkaPublisher) Publish(ctx context.Context, topic string, key, value []byte) error {
	res := p.cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: key, Value: value})
	if err := res.FirstErr(); err != nil {
		return fmt.Errorf("produce to %s: %w", topic, err)
	}
	return nil
}

// Ping checks that at least one broker answers.
func (p *KafkaPublisher) Ping(ctx context.Context) error { return p.cl.Ping(ctx) }

// Close flushes nothing (every send is synchronous) and closes connections.
func (p *KafkaPublisher) Close() { p.cl.Close() }
