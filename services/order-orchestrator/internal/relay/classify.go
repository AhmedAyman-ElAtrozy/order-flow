package relay

import (
	"errors"

	"github.com/twmb/franz-go/pkg/kerr"
)

// permanentCodes are the Kafka errors that say THIS RECORD (its size or content), its topic, or
// our permission to write it can never succeed by retrying the same send (Gate #3, ADR-050).
// Only these count toward quarantine.
//
// Deliberately NOT here, so they are never counted and the row is retried forever, as during an
// outage:
//   - every retriable error (kerr's Retriable flag: LEADER_NOT_AVAILABLE, NOT_ENOUGH_REPLICAS,
//     REQUEST_TIMED_OUT, NOT_LEADER_FOR_PARTITION, NETWORK_EXCEPTION, ...);
//   - non-retriable errors about the producer session, not the record (OUT_OF_ORDER_SEQUENCE_NUMBER,
//     INVALID_PRODUCER_EPOCH, UNKNOWN_PRODUCER_ID, ...): the client resets its session;
//   - UNKNOWN_SERVER_ERROR and any other code not listed: unknown is never the row's fault;
//   - client give-ups (kgo.ErrRecordTimeout, kgo.ErrRecordRetries), the relay's own 30 s no-ack
//     deadline (context.DeadlineExceeded), network errors and errors with no Kafka code at all.
var permanentCodes = map[int16]bool{
	kerr.MessageTooLarge.Code:             true, // also franz-go's own pre-send size check
	kerr.RecordListTooLarge.Code:          true,
	kerr.InvalidRecord.Code:               true,
	kerr.InvalidTopicException.Code:       true,
	kerr.TopicAuthorizationFailed.Code:    true,
	kerr.ClusterAuthorizationFailed.Code:  true,
	kerr.PolicyViolation.Code:             true,
	kerr.UnsupportedForMessageFormat.Code: true,
	kerr.InvalidRequiredAcks.Code:         true,
}

// IsPermanent reports whether a failed send can never succeed as it is, so it may count toward
// the row's quarantine. Anything it does not recognise is NOT permanent.
func IsPermanent(err error) bool {
	var ke *kerr.Error
	if !errors.As(err, &ke) {
		return false
	}
	return !ke.Retriable && permanentCodes[ke.Code]
}
