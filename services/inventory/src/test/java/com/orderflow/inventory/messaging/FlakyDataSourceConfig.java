package com.orderflow.inventory.messaging;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.datasource.DelegatingDataSource;

/**
 * Test only: wraps the REAL Hikari DataSource so a test can "take the database down". While down,
 * every getConnection() fails like an unreachable Postgres would; the real database is untouched,
 * so the other test classes keep working.
 */
@TestConfiguration
public class FlakyDataSourceConfig {

    public static final AtomicBoolean DOWN = new AtomicBoolean(false);
    public static final AtomicInteger REFUSED = new AtomicInteger();

    @Bean
    static BeanPostProcessor flakyDataSourceWrapper() {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String name) {
                if (bean instanceof DataSource ds && !(bean instanceof FlakyDataSource)) {
                    return new FlakyDataSource(ds);
                }
                return bean;
            }
        };
    }

    static final class FlakyDataSource extends DelegatingDataSource {
        FlakyDataSource(DataSource target) {
            super(target);
        }

        @Override
        public Connection getConnection() throws SQLException {
            check();
            return super.getConnection();
        }

        @Override
        public Connection getConnection(String user, String password) throws SQLException {
            check();
            return super.getConnection(user, password);
        }

        private static void check() throws SQLException {
            if (DOWN.get()) {
                REFUSED.incrementAndGet();
                throw new SQLTransientConnectionException("test: database is down", "08001");
            }
        }
    }
}
