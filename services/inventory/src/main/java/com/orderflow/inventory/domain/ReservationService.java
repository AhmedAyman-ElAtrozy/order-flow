package com.orderflow.inventory.domain;

import com.orderflow.inventory.domain.ReserveResult.AlreadyExists;
import com.orderflow.inventory.domain.ReserveResult.RejectReason;
import com.orderflow.inventory.domain.ReserveResult.Rejected;
import com.orderflow.inventory.domain.ReserveResult.Reserved;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.ReservationRepository.Line;
import com.orderflow.inventory.persistence.ReservationRepository.Status;
import com.orderflow.inventory.persistence.StockRepository;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * All-or-nothing stock reservation for one order (ADR-027).
 *
 * <ul>
 *   <li><b>No oversell:</b> each line is ONE conditional UPDATE ({@link StockRepository#tryDecrement});
 *       stock is never read and then written (rule 9).
 *   <li><b>No partial decrement:</b> the whole attempt runs inside a NESTED transaction. Called
 *       from a handler's transaction (Task 11) that is a JDBC SAVEPOINT; a rejection rolls back to
 *       it, undoing the reservation row and every decrement, while the handler's own writes (inbox
 *       row, then the InventoryRejected outbox row) stay in the outer transaction and commit.
 *       Called on its own, NESTED simply starts a transaction.
 *   <li><b>No deadlock:</b> lines are decremented in SKU order, so two orders over the same SKUs
 *       always lock rows in the same order.
 *   <li><b>Idempotent per order:</b> the reservation row is claimed FIRST with
 *       {@code ON CONFLICT (order_id) DO NOTHING}; a second attempt finds it and returns the
 *       existing outcome without touching stock.
 * </ul>
 */
@Service
public class ReservationService {

    static final int MIN_QTY = 1;
    static final int MAX_QTY = 1000;

    private final StockRepository stock;
    private final ReservationRepository reservations;
    private final TransactionTemplate nested;

    public ReservationService(StockRepository stock, ReservationRepository reservations, PlatformTransactionManager txm) {
        this.stock = stock;
        this.reservations = reservations;
        this.nested = new TransactionTemplate(txm);
        this.nested.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
    }

    public ReserveResult reserve(UUID orderId, List<Item> items) {
        List<Item> sorted = validateAndSort(items);
        if (sorted.isEmpty()) {
            throw new IllegalArgumentException("an order has 1 to 50 lines");
        }
        // Defensive (the gateway already rejects these): decided before any write.
        for (Item item : sorted) {
            if (item.quantity() < MIN_QTY || item.quantity() > MAX_QTY) {
                return new Rejected(RejectReason.INVALID_QUANTITY, item.sku());
            }
        }
        return nested.execute(tx -> {
            UUID reservationId = UUID.randomUUID();
            // 1. Claim the order's single reservation slot. A concurrent attempt for the same
            //    order blocks here until this transaction ends.
            if (!reservations.insertIfAbsent(reservationId, orderId, Status.RESERVED)) {
                ReservationRepository.Reservation existing = reservations.findByOrderId(orderId).orElseThrow();
                return new AlreadyExists(existing.id(), existing.status(), toItems(reservations.lines(existing.id())));
            }
            // 2. Decrement each line, in SKU order, with one conditional UPDATE each.
            for (Item item : sorted) {
                if (!stock.tryDecrement(item.sku(), item.quantity())) {
                    // The read below only LABELS the failure; it decides nothing about stock.
                    RejectReason reason = stock.exists(item.sku()) ? RejectReason.OUT_OF_STOCK : RejectReason.UNKNOWN_SKU;
                    // Roll back to the savepoint: the reservation row and the decrements of the
                    // earlier lines are undone; the caller's transaction continues.
                    tx.setRollbackOnly();
                    return new Rejected(reason, item.sku());
                }
            }
            // 3. Record the lines (FK to stock; the rows are already locked by the UPDATEs).
            for (Item item : sorted) {
                reservations.insertLine(reservationId, new Line(item.sku(), item.quantity()));
            }
            return new Reserved(reservationId, sorted);
        });
    }

    /**
     * Sorted by SKU for a fixed lock order. Duplicate SKUs break the contract (SKUs are unique
     * within an order), so they are a caller error, not a business rejection.
     */
    private static List<Item> validateAndSort(List<Item> items) {
        if (items == null) {
            throw new IllegalArgumentException("items is required");
        }
        Set<String> seen = new HashSet<>();
        for (Item item : items) {
            if (item == null || item.sku() == null || !seen.add(item.sku())) {
                throw new IllegalArgumentException("SKUs must be present and unique within an order");
            }
        }
        List<Item> sorted = new ArrayList<>(items);
        sorted.sort(Comparator.comparing(Item::sku));
        return List.copyOf(sorted);
    }

    private static List<Item> toItems(List<Line> lines) {
        return lines.stream().map(l -> new Item(l.sku(), l.quantity())).toList();
    }
}
