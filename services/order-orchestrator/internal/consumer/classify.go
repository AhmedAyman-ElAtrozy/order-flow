package consumer

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kerr"
)

// Transient reports whether a handler error is an infrastructure problem that retrying will fix
// once the cause clears (docs/failure-policy.md). Such a record is retried FOREVER with capped
// back-off and its offset is never committed (rules 3 and 4).
//
// Everything else (constraint violations that are not the inbox duplicate, data the handler
// cannot process, unexpected bugs) is PERMANENT: it gets a bounded number of attempts and then
// goes to the DLQ, so one poison record cannot block its partition forever.
//
// When in doubt about an infrastructure error, this answers true: wrongly retrying forever stalls
// one partition (visible: ConsumerRetriesGrowing), while wrongly dead-lettering during an outage
// would push good records aside.
func Transient(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return transientSQLState(pgErr.Code)
	}
	var connErr *pgconn.ConnectError
	if errors.As(err, &connErr) {
		return true
	}
	if pgconn.Timeout(err) || pgconn.SafeToRetry(err) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var kafkaErr *kerr.Error
	if errors.As(err, &kafkaErr) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	// Errors that lost their type on the way up (a driver or pool wrapping with %v).
	msg := strings.ToLower(err.Error())
	for _, s := range []string{"connection refused", "connection reset", "broken pipe", "conn closed", "closed pool",
		"failed to connect", "timeout", "timed out", "too many clients", "the database system is"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

// transientSQLState: Postgres error classes that a retry can outlive.
//   - 08: connection exception;
//   - 40001 serialization failure, 40P01 deadlock detected;
//   - 53: insufficient resources (too many connections, out of memory or disk);
//   - 57P01-57P05: admin shutdown, crash shutdown, cannot connect now, idle timeouts;
//   - 55P03 lock not available; 58000 / 58030 system and I/O errors.
//
// Everything else (23 integrity constraint, 22 data exception, 42 syntax or access rule, ...) is a
// fact about the data or the code: retrying cannot change the answer.
func transientSQLState(code string) bool {
	switch {
	case strings.HasPrefix(code, "08"), strings.HasPrefix(code, "53"), strings.HasPrefix(code, "57P"):
		return true
	}
	switch code {
	case "40001", "40P01", "55P03", "58000", "58030":
		return true
	}
	return false
}
