package com.orderflow.inventory.messaging.in;

import java.io.InterruptedIOException;
import java.net.SocketException;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.concurrent.TimeoutException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;

/**
 * Transient or permanent (docs/failure-policy.md, Task 28).
 *
 * <p>TRANSIENT = an infrastructure problem that retrying outlives: the database or Kafka is
 * unreachable, a timeout, a deadlock or serialization failure, an exhausted pool. Such a record is
 * retried forever and never committed (rules 3 and 4).
 *
 * <p>Everything else is PERMANENT (a constraint violation that is not the inbox duplicate, data
 * the handler cannot process, a bug): bounded attempts, then the DLQ, then the commit.
 *
 * <p>The whole cause chain is inspected, because Spring wraps the listener's exception
 * ({@code ListenerExecutionFailedException}) and JDBC errors ({@code CannotCreateTransactionException}).
 * When in doubt about infrastructure the answer is "transient": a stalled partition is visible
 * (ConsumerRetriesGrowing), a good record dead-lettered during an outage is not.
 */
public final class FailureClassifier {

    private FailureClassifier() {}

    public static boolean isTransient(Throwable ex) {
        for (Throwable t = ex; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof TransientDataAccessException
                    || t instanceof RecoverableDataAccessException
                    || t instanceof DataAccessResourceFailureException // includes CannotGetJdbcConnectionException
                    || t instanceof CannotCreateTransactionException
                    || t instanceof SQLTransientException // includes SQLTransientConnectionException (Hikari pool timeout)
                    || t instanceof SQLRecoverableException
                    || t instanceof SQLNonTransientConnectionException
                    || t instanceof SocketException // includes ConnectException
                    || t instanceof InterruptedIOException // includes SocketTimeoutException
                    || t instanceof TimeoutException
                    || t instanceof org.apache.kafka.common.KafkaException) {
                return true;
            }
            if (t instanceof SQLException sql && transientSqlState(sql.getSQLState())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Postgres classes a retry can outlive: 08 connection exception, 40001 serialization failure,
     * 40P01 deadlock, 53 insufficient resources, 57P0x shutdown or cannot connect now, 55P03 lock
     * not available, 58000/58030 system and I/O errors. 23 (constraints), 22 (data) and 42 (a bug)
     * are permanent.
     */
    static boolean transientSqlState(String state) {
        if (state == null) {
            return false;
        }
        return state.startsWith("08") || state.startsWith("53") || state.startsWith("57P")
                || state.equals("40001") || state.equals("40P01") || state.equals("55P03")
                || state.equals("58000") || state.equals("58030");
    }

    /** The innermost exception, for the x-dlq-error header ("SimpleName: message"). */
    public static Throwable root(Throwable ex) {
        Throwable root = ex;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root;
    }
}
