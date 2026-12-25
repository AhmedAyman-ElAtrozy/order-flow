package com.orderflow.inventory.persistence;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Reservations and their lines. Plain SQL through JdbcClient. */
@Repository
public class ReservationRepository {

    /**
     * REJECTED: a tombstone with no lines. Either the order was answered with InventoryRejected
     * (ADR-028), or it was cancelled before any OrderCreated was applied (D-82, no event emitted).
     */
    public enum Status { RESERVED, COMMITTED, RELEASED, REJECTED }

    public record Reservation(UUID id, UUID orderId, Status status) {}

    public record Line(String sku, int quantity) {}

    private final JdbcClient jdbc;

    public ReservationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Claims the order's single reservation slot. {@code UNIQUE(order_id)} plus
     * {@code ON CONFLICT DO NOTHING}: a second attempt for the same order inserts nothing and
     * returns false, and a concurrent one waits for the first transaction and then returns
     * false too.
     */
    public boolean insertIfAbsent(UUID id, UUID orderId, Status status) {
        int rows = jdbc.sql("""
                INSERT INTO reservations (id, order_id, status) VALUES (:id, :orderId, :status)
                ON CONFLICT (order_id) DO NOTHING
                """)
                .param("id", id)
                .param("orderId", orderId)
                .param("status", status.name())
                .update();
        return rows == 1;
    }

    public void insertLine(UUID reservationId, Line line) {
        jdbc.sql("INSERT INTO reservation_items (reservation_id, sku, quantity) VALUES (:rid, :sku, :qty)")
                .param("rid", reservationId)
                .param("sku", line.sku())
                .param("qty", line.quantity())
                .update();
    }

    public Optional<Reservation> findByOrderId(UUID orderId) {
        return jdbc.sql("SELECT id, order_id, status FROM reservations WHERE order_id = :orderId")
                .param("orderId", orderId)
                .query((rs, n) -> new Reservation(
                        rs.getObject("id", UUID.class),
                        rs.getObject("order_id", UUID.class),
                        Status.valueOf(rs.getString("status"))))
                .optional();
    }

    public List<Line> lines(UUID reservationId) {
        return jdbc.sql("SELECT sku, quantity FROM reservation_items WHERE reservation_id = :rid ORDER BY sku")
                .param("rid", reservationId)
                .query((rs, n) -> new Line(rs.getString("sku"), rs.getInt("quantity")))
                .list();
    }

    /**
     * RESERVED to RELEASED, exactly once (rule 9). The WHERE clause is the guard: a second
     * release, or a release after commit, matches no row and returns empty, so the caller adds
     * stock back only when this returns the reservation id.
     */
    public Optional<UUID> markReleased(UUID orderId) {
        return transition(orderId, Status.RESERVED, Status.RELEASED);
    }

    /** RESERVED to COMMITTED, exactly once. Empty after a release or a previous commit. */
    public Optional<UUID> markCommitted(UUID orderId) {
        return transition(orderId, Status.RESERVED, Status.COMMITTED);
    }

    /**
     * Turns a just-claimed reservation into a REJECTED tombstone (ADR-028). Runs after the
     * savepoint rollback, in the same transaction that claimed the row, so the order's slot is
     * never free in between.
     */
    public boolean markRejected(UUID reservationId) {
        return jdbc.sql("UPDATE reservations SET status = 'REJECTED', updated_at = now() WHERE id = :id AND status = 'RESERVED'")
                .param("id", reservationId)
                .update() == 1;
    }

    private Optional<UUID> transition(UUID orderId, Status from, Status to) {
        return jdbc.sql("""
                UPDATE reservations SET status = :to, updated_at = now()
                 WHERE order_id = :orderId AND status = :from
                RETURNING id
                """)
                .param("to", to.name())
                .param("orderId", orderId)
                .param("from", from.name())
                .query(UUID.class)
                .optional();
    }
}
