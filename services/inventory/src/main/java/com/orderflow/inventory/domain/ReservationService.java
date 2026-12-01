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
 * All-or-nothing stock reservation for one order (ADR-027, ADR-028).
 *
 * <ul>
 *   <li><b>Answer once:</b> the order's reservations row is claimed FIRST with
 *       {@code ON CONFLICT (order_id) DO NOTHING}. If it already exists (RESERVED, COMMITTED,
 *       RELEASED or REJECTED), the first answer stands: {@link AlreadyExists}, stock untouched.
 *   <li><b>No oversell:</b> each line is ONE conditional UPDATE ({@link StockRepository#tryDecrement});
 *       stock is never read and then written (rule 9).
 *   <li><b>No partial decrement:</b> the decrements run under a SAVEPOINT (a NESTED transaction).
 *       A rejection rolls back to it, undoing every decrement and line, then the claimed row
 *       becomes a REJECTED tombstone in the same (outer) transaction, so the order's slot is never
 *       free in between. The caller's writes (inbox row, outbox row) commit with it.
 *   <li><b>No deadlock:</b> lines are decremented in SKU order, so two orders over the same SKUs
 *       always lock rows in the same order.
 * </ul>
 *
 * <p>Joins the caller's transaction (a Task 11 handler); called on its own it starts one.
 */
@Service
public class ReservationService {

    static final int MIN_QTY = 1;
    static final int MAX_QTY = 1000;

    private final StockRepository stock;
    private final ReservationRepository reservations;
    private final TransactionTemplate required;
    private final TransactionTemplate nested;

    public ReservationService(StockRepository stock, ReservationRepository reservations, PlatformTransactionManager txm) {
        this.stock = stock;
        this.reservations = reservations;
        this.required = new TransactionTemplate(txm);
        this.required.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        this.nested = new TransactionTemplate(txm);
        this.nested.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
    }

    public ReserveResult reserve(UUID orderId, List<Item> items) {
        List<Item> sorted = validateAndSort(items);
        return required.execute(outer -> {
            UUID reservationId = UUID.randomUUID();
            // 1. Claim the order's single slot. A concurrent attempt for the same order blocks
            //    here until this transaction ends, then finds the row.
            if (!reservations.insertIfAbsent(reservationId, orderId, Status.RESERVED)) {
                ReservationRepository.Reservation existing = reservations.findByOrderId(orderId).orElseThrow();
                return new AlreadyExists(existing.id(), existing.status(), toItems(reservations.lines(existing.id())));
            }
            // 2. Defensive quantity check (the gateway already rejects these). No stock touched.
            for (Item item : sorted) {
                if (item.quantity() < MIN_QTY || item.quantity() > MAX_QTY) {
                    reservations.markRejected(reservationId);
                    return new Rejected(RejectReason.INVALID_QUANTITY, item.sku());
                }
            }
            // 3. Decrements and lines under a savepoint.
            ReserveResult result = nested.execute(savepoint -> {
                for (Item item : sorted) {
                    if (!stock.tryDecrement(item.sku(), item.quantity())) {
                        // The read below only LABELS the failure; it decides nothing about stock.
                        RejectReason reason = stock.exists(item.sku()) ? RejectReason.OUT_OF_STOCK : RejectReason.UNKNOWN_SKU;
                        savepoint.setRollbackOnly(); // roll back to the savepoint: earlier decrements undone
                        return new Rejected(reason, item.sku());
                    }
                }
                for (Item item : sorted) {
                    reservations.insertLine(reservationId, new Line(item.sku(), item.quantity()));
                }
                return new Reserved(reservationId, sorted);
            });
            // 4. A rejected order keeps its row as a tombstone (ADR-028).
            if (result instanceof Rejected) {
                reservations.markRejected(reservationId);
            }
            return result;
        });
    }

    /**
     * Sorted by SKU for a fixed lock order. Duplicate SKUs break the contract (SKUs are unique
     * within an order), so they are a caller error, not a business rejection.
     */
    private static List<Item> validateAndSort(List<Item> items) {
        if (items == null || items.isEmpty()) {
            throw new IllegalArgumentException("an order has 1 to 50 lines");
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
