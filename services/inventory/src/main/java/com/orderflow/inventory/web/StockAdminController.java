package com.orderflow.inventory.web;

import com.orderflow.inventory.persistence.StockRepository;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * TEST PROFILE ONLY: seed and read stock levels for tests and demos. {@code @Profile("test")}
 * means the bean does not exist in the default profile, so these routes are a 404 there (a test
 * proves it). Stock in production would come from a stock-keeping process, which is out of scope.
 */
@RestController
@Profile("test")
@RequestMapping("/test/stock")
public class StockAdminController {

    private static final Pattern SKU = Pattern.compile("^[A-Z0-9][A-Z0-9-]{1,63}$");

    public record StockLevel(Integer available) {}

    private final StockRepository stock;

    public StockAdminController(StockRepository stock) {
        this.stock = stock;
    }

    @PutMapping("/{sku}")
    public ResponseEntity<Map<String, Object>> put(@PathVariable String sku, @RequestBody StockLevel body) {
        if (!SKU.matcher(sku).matches() || body == null || body.available() == null || body.available() < 0) {
            return ResponseEntity.badRequest().body(Map.of("error", "VALIDATION_FAILED"));
        }
        stock.upsert(sku, body.available());
        return ResponseEntity.ok(Map.of("sku", sku, "available", body.available()));
    }

    @GetMapping("/{sku}")
    public ResponseEntity<Map<String, Object>> get(@PathVariable String sku) {
        return stock.available(sku)
                .<ResponseEntity<Map<String, Object>>>map(a -> ResponseEntity.ok(Map.of("sku", sku, "available", a)))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }
}
