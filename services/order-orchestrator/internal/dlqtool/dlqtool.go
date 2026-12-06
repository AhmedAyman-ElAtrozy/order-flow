// Package dlqtool reads dead-letter topics and replays a record to its source topic
// (scripts/dlq.ps1, cmd/dlq; Task 28, ADR-047). It is an operator tool: it never runs inside a
// service and changes no database state. A replay produces the ORIGINAL key and value bytes
// unchanged to the source topic; the consumers' inbox makes a replay of an applied event a no-op.
package dlqtool

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// SourceTopics are the topics whose DLQs this tool handles (contracts/topics.md).
var SourceTopics = []string{"orderflow.orders.v1", "orderflow.inventory.v1"}

// EnvelopeReasons are DLQ reasons that describe the BYTES themselves: replaying the same bytes
// fails the same way, so Replay refuses them unless forced.
var EnvelopeReasons = map[string]bool{"NOT_JSON": true, "ENVELOPE_INVALID": true, "DATA_INVALID": true, "KEY_MISMATCH": true}

// ReplayedFromHeader marks a replayed record on the source topic with its DLQ coordinate.
const ReplayedFromHeader = "x-replayed-from"

// Record is one DLQ (or source) record.
type Record struct {
	Topic     string            `json:"topic"`
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
	Timestamp time.Time         `json:"timestamp"`
	Key       string            `json:"key"`
	Value     string            `json:"value,omitempty"`
	Headers   map[string]string `json:"headers"`
	key       []byte
	value     []byte
}

// Coordinate is "<topic>/<partition>/<offset>".
func (r *Record) Coordinate() string { return fmt.Sprintf("%s/%d/%d", r.Topic, r.Partition, r.Offset) }

func toRecord(r *kgo.Record) Record {
	h := map[string]string{}
	for _, x := range r.Headers {
		h[x.Key] = string(x.Value)
	}
	return Record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Timestamp: r.Timestamp,
		Key: string(r.Key), Value: string(r.Value), Headers: h, key: r.Key, value: r.Value}
}

// Tool holds one Kafka client.
type Tool struct {
	cl      *kgo.Client
	brokers []string
	adm     *kadm.Client
}

// New connects to the brokers. A replay is produced with acks=all to the EXACT partition named by
// x-original-partition, so it lands behind its own key's history whoever produced the original.
func New(brokers []string) (*Tool, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerLinger(0), kgo.DialTimeout(5*time.Second))
	if err != nil {
		return nil, err
	}
	return &Tool{cl: cl, adm: kadm.NewClient(cl), brokers: brokers}, nil
}

// Close releases the client.
func (t *Tool) Close() { t.cl.Close() }

// Counts returns records per partition (end - start offset) of a topic.
func (t *Tool) Counts(ctx context.Context, topic string) (map[int32]int64, error) {
	starts, err := t.adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	ends, err := t.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	out := map[int32]int64{}
	var ferr error
	ends.Each(func(e kadm.ListedOffset) {
		if e.Err != nil {
			ferr = e.Err
			return
		}
		s, ok := starts.Lookup(e.Topic, e.Partition)
		if !ok || s.Err != nil {
			ferr = fmt.Errorf("no start offset for %s/%d", e.Topic, e.Partition)
			return
		}
		out[e.Partition] = e.Offset - s.Offset
	})
	return out, ferr
}

// All reads every record currently in the topic (dev-sized topics only).
func (t *Tool) All(ctx context.Context, topic string) ([]Record, error) {
	return t.scan(ctx, topic, 0)
}

// Latest returns at most n of the newest records of the topic, newest first.
func (t *Tool) Latest(ctx context.Context, topic string, n int) ([]Record, error) {
	recs, err := t.scan(ctx, topic, n)
	if err != nil {
		return nil, err
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].Timestamp.After(recs[j].Timestamp) })
	if len(recs) > n {
		recs = recs[:n]
	}
	return recs, nil
}

// scan reads each partition from max(start, end-tail) (tail 0 = from the start) to its end.
func (t *Tool) scan(ctx context.Context, topic string, tail int) ([]Record, error) {
	starts, err := t.adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	ends, err := t.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	from := map[string]map[int32]kgo.Offset{topic: {}}
	want := map[int32]int64{}
	ends.Each(func(e kadm.ListedOffset) {
		s, _ := starts.Lookup(e.Topic, e.Partition)
		begin := s.Offset
		if tail > 0 && e.Offset-int64(tail) > begin {
			begin = e.Offset - int64(tail)
		}
		if e.Offset > begin {
			from[topic][e.Partition] = kgo.NewOffset().At(begin)
			want[e.Partition] = e.Offset
		}
	})
	if len(want) == 0 {
		return nil, nil
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(t.brokers...), kgo.ConsumePartitions(from),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	var out []Record
	done := map[int32]bool{}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for len(done) < len(want) {
		f := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return out, fmt.Errorf("reading %s: %w", topic, ctx.Err())
		}
		f.EachRecord(func(r *kgo.Record) {
			out = append(out, toRecord(r))
			if r.Offset+1 >= want[r.Partition] {
				done[r.Partition] = true
			}
		})
	}
	return out, nil
}

// Fetch reads the record at partition/offset.
func (t *Tool) Fetch(ctx context.Context, topic string, partition int32, offset int64) (*Record, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(t.brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {partition: kgo.NewOffset().At(offset)}}))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		f := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil, fmt.Errorf("no record at %s/%d/%d", topic, partition, offset)
		}
		var found *Record
		f.EachRecord(func(r *kgo.Record) {
			if found == nil && r.Offset == offset {
				x := toRecord(r)
				found = &x
			}
		})
		if found != nil {
			return found, nil
		}
	}
}

// ErrRefused: the record is in the DLQ for an envelope problem; replaying the same bytes fails
// the same way. Pass force only after fixing the consumer that rejected it.
var ErrRefused = errors.New("refused")

// Replay produces rec's original key and value bytes to its source topic, adding only the
// x-replayed-from header, and returns where it landed.
func (t *Tool) Replay(ctx context.Context, rec *Record, force bool) (*Record, error) {
	src := rec.Headers["x-original-topic"]
	if src == "" || src+".dlq" != rec.Topic {
		return nil, fmt.Errorf("%w: x-original-topic %q does not match the DLQ topic %s", ErrRefused, src, rec.Topic)
	}
	if reason := rec.Headers["x-dlq-reason"]; EnvelopeReasons[reason] && !force {
		return nil, fmt.Errorf("%w: x-dlq-reason %s is a problem of the bytes themselves; a replay would fail the same way (use -Force after fixing the consumer)", ErrRefused, reason)
	}
	part, err := strconv.ParseInt(rec.Headers["x-original-partition"], 10, 32)
	if err != nil || part < 0 {
		return nil, fmt.Errorf("%w: x-original-partition %q is not a partition number", ErrRefused, rec.Headers["x-original-partition"])
	}
	out := &kgo.Record{Topic: src, Partition: int32(part), Key: rec.key, Value: rec.value,
		Headers: []kgo.RecordHeader{{Key: ReplayedFromHeader, Value: []byte(rec.Coordinate())}}}
	if err := t.cl.ProduceSync(ctx, out).FirstErr(); err != nil {
		return nil, fmt.Errorf("replay produce: %w", err)
	}
	r := toRecord(out)
	return &r, nil
}

// Unreplayed returns the DLQ records of dlqTopic that have no replay (a record on the source
// topic whose x-replayed-from names them).
func (t *Tool) Unreplayed(ctx context.Context, dlqTopic string) ([]Record, error) {
	dlq, err := t.All(ctx, dlqTopic)
	if err != nil {
		return nil, err
	}
	if len(dlq) == 0 {
		return nil, nil
	}
	src, err := t.All(ctx, strings.TrimSuffix(dlqTopic, ".dlq"))
	if err != nil {
		return nil, err
	}
	replayed := map[string]bool{}
	for _, r := range src {
		if c := r.Headers[ReplayedFromHeader]; c != "" {
			replayed[c] = true
		}
	}
	var out []Record
	for _, r := range dlq {
		if !replayed[r.Coordinate()] {
			out = append(out, r)
		}
	}
	return out, nil
}
