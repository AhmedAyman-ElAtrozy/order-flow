package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Gate #3: only a PERMANENT send error (the record itself, its topic or our permission can never
// succeed) counts toward quarantine. Every value here is the real error the franz-go client
// returns, wrapped the way Publish and the relay wrap it.
func TestIsPermanentOnlyForRecordTopicAndAuthorizationErrors(t *testing.T) {
	wrap := func(err error) error {
		return &publishError{seq: 1, eventID: "e", orderID: "o", err: fmt.Errorf("produce to orderflow.orders.v1: %w", err)}
	}
	permanent := []error{
		kerr.MessageTooLarge,
		fmt.Errorf("%w (uncompressed_bytes=%d)", kerr.MessageTooLarge, 1_100_000), // franz-go's client-side check
		kerr.RecordListTooLarge,
		kerr.InvalidRecord,
		kerr.InvalidTopicException,
		kerr.TopicAuthorizationFailed,
		kerr.ClusterAuthorizationFailed,
		kerr.PolicyViolation,
		kerr.UnsupportedForMessageFormat,
		kerr.InvalidRequiredAcks,
	}
	transient := []error{
		// retriable broker answers
		kerr.LeaderNotAvailable,
		kerr.NotLeaderForPartition,
		kerr.NotEnoughReplicas,
		kerr.NotEnoughReplicasAfterAppend,
		kerr.RequestTimedOut,
		kerr.NetworkException,
		kerr.UnknownTopicOrPartition,
		kerr.CorruptMessage,
		kerr.KafkaStorageError,
		kerr.ThrottlingQuotaExceeded,
		// non-retriable but not about the record: producer-session state, or unknown
		kerr.UnknownServerError,
		kerr.OutOfOrderSequenceNumber,
		kerr.InvalidProducerEpoch,
		kerr.UnknownProducerID,
		// client-side give-ups, the relay's own 30 s deadline, network errors, anything unknown
		kgo.ErrRecordTimeout,
		kgo.ErrRecordRetries,
		kgo.ErrClientClosed,
		fmt.Errorf("no ack within %v: %w", DefaultSendTimeout, context.DeadlineExceeded),
		context.Canceled,
		&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
		io.EOF,
		errors.New("something nobody classified"),
	}
	for _, err := range permanent {
		if !IsPermanent(wrap(err)) {
			t.Errorf("IsPermanent(%v) = false, want true", err)
		}
	}
	for _, err := range transient {
		if IsPermanent(wrap(err)) {
			t.Errorf("IsPermanent(%v) = true, want false: a retriable, timeout, network or unknown error must never count toward quarantine", err)
		}
	}
	if IsPermanent(nil) {
		t.Error("IsPermanent(nil) = true")
	}
}
