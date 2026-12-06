package com.orderflow.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.messaging.in.FailureClassifier;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.transaction.CannotCreateTransactionException;

class FailureClassifierTest {

    private static Exception wrapped(Throwable t) {
        return new ListenerExecutionFailedException("listener failed", t);
    }

    @Test
    void infrastructureErrorsAreTransient() {
        assertThat(FailureClassifier.isTransient(wrapped(new CannotCreateTransactionException("no tx",
                new SQLTransientConnectionException("test: database is down", "08001"))))).isTrue();
        assertThat(FailureClassifier.isTransient(wrapped(new CannotGetJdbcConnectionException("down")))).isTrue();
        assertThat(FailureClassifier.isTransient(wrapped(new CannotAcquireLockException("deadlock")))).isTrue();
        assertThat(FailureClassifier.isTransient(wrapped(new RuntimeException(new SQLException("deadlock", "40P01"))))).isTrue();
        assertThat(FailureClassifier.isTransient(wrapped(new RuntimeException(new SQLException("serialization", "40001"))))).isTrue();
        assertThat(FailureClassifier.isTransient(wrapped(new RuntimeException(new SQLException("too many clients", "53300"))))).isTrue();
        assertThat(FailureClassifier.isTransient(wrapped(new RuntimeException(new ConnectException("refused"))))).isTrue();
        assertThat(FailureClassifier.isTransient(wrapped(new RuntimeException(new SocketTimeoutException("read"))))).isTrue();
        assertThat(FailureClassifier.isTransient(new IllegalStateException("DLQ send failed; the source record will be retried",
                new ExecutionException(new org.apache.kafka.common.errors.TimeoutException("expired"))))).isTrue();
        assertThat(FailureClassifier.isTransient(new IllegalStateException("DLQ send failed", new TimeoutException())) ).isTrue();
    }

    @Test
    void dataAndCodeErrorsArePermanent() {
        assertThat(FailureClassifier.isTransient(wrapped(new DataIntegrityViolationException("check",
                new SQLException("violates check constraint", "23514"))))).isFalse();
        assertThat(FailureClassifier.isTransient(wrapped(new DuplicateKeyException("unique", new SQLException("dup", "23505"))))).isFalse();
        assertThat(FailureClassifier.isTransient(wrapped(new RuntimeException(new SQLException("bad column", "42703"))))).isFalse();
        assertThat(FailureClassifier.isTransient(wrapped(new IllegalStateException("TEST HOOK: permanent failure")))).isFalse();
        assertThat(FailureClassifier.isTransient(wrapped(new NullPointerException()))).isFalse();
    }
}
