package com.orderflow.inventory.web;

import com.orderflow.inventory.persistence.ReservationRepository;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * TEST PROFILE ONLY (Task 17 demo): read an order's reservation status (RESERVED, COMMITTED,
 * RELEASED or REJECTED). Read-only. Absent in the default profile, like StockAdminController.
 */
@RestController
@Profile("test")
@RequestMapping("/test/reservations")
public class ReservationAdminController {

    private final ReservationRepository reservations;

    public ReservationAdminController(ReservationRepository reservations) {
        this.reservations = reservations;
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Map<String, Object>> get(@PathVariable String orderId) {
        UUID id;
        try {
            id = UUID.fromString(orderId);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.notFound().build();
        }
        return reservations.findByOrderId(id)
                .<ResponseEntity<Map<String, Object>>>map(r -> ResponseEntity.ok(Map.of("orderId", orderId, "status", r.status().name())))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }
}
