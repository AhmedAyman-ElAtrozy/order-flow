package com.orderflow.inventory.persistence;

import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Stock levels. Plain SQL through JdbcClient.
 *
 * <p>Rule 9: stock is never read-then-written. {@link #tryDecrement} is ONE conditional
 * statement; Postgres row-locks the SKU while it evaluates {@code available >= qty}, so two
 * concurrent decrements cannot both see the same last unit.
 */
@Repository
public class StockRepository {

    private final JdbcClient jdbc;

    public StockRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Takes {@code quantity} units if, and only if, that many are available.
     *
     * @return true if the row was updated (units taken), false if the SKU is unknown or has
     *     too few units. The caller tells the two apart with {@link #exists}.
     */
    public boolean tryDecrement(String sku, int quantity) {
        int rows = jdbc.sql("""
                UPDATE stock SET available = available - :qty, updated_at = now()
                 WHERE sku = :sku AND available >= :qty
                """)
                .param("qty", quantity)
                .param("sku", sku)
                .update();
        return rows == 1;
    }

    /** Puts units back (release). One statement, no read. */
    public boolean increment(String sku, int quantity) {
        int rows = jdbc.sql("UPDATE stock SET available = available + :qty, updated_at = now() WHERE sku = :sku")
                .param("qty", quantity)
                .param("sku", sku)
                .update();
        return rows == 1;
    }

    public boolean exists(String sku) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM stock WHERE sku = :sku)")
                .param("sku", sku)
                .query(Boolean.class)
                .single();
    }

    public Optional<Integer> available(String sku) {
        return jdbc.sql("SELECT available FROM stock WHERE sku = :sku")
                .param("sku", sku)
                .query(Integer.class)
                .optional();
    }

    /** Sets a SKU's level (test seeding and the test-profile admin endpoint only). */
    public void upsert(String sku, int available) {
        jdbc.sql("""
                INSERT INTO stock (sku, available) VALUES (:sku, :available)
                ON CONFLICT (sku) DO UPDATE SET available = EXCLUDED.available, updated_at = now()
                """)
                .param("sku", sku)
                .param("available", available)
                .update();
    }
}
