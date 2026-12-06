package com.orderflow.inventory.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.orderflow.inventory.TestData;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;

/** The Flyway migration ran as inventory_svc and created exactly the agreed schema. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class MigrationTest {

    @Autowired
    JdbcClient jdbc;

    @Test
    void connectsAsInventorySvcInSchemaInventory() {
        assertThat(jdbc.sql("SELECT current_user").query(String.class).single()).isEqualTo("inventory_svc");
        assertThat(jdbc.sql("SELECT current_schema()").query(String.class).single()).isEqualTo("inventory");
    }

    @Test
    void migrationsAppliedByInventorySvc() {
        List<Map<String, Object>> rows = jdbc.sql(
                        "SELECT version, installed_by, success FROM inventory.flyway_schema_history WHERE version IS NOT NULL ORDER BY installed_rank")
                .query()
                .listOfRows();
        assertThat(rows).extracting(r -> r.get("version")).containsExactly("1", "2", "3", "4");
        assertThat(rows).allSatisfy(r -> assertThat(r).containsEntry("installed_by", "inventory_svc").containsEntry("success", true));
    }

    @Test
    void reservationStatusAllowsTheRejectedTombstone() {
        String def = jdbc.sql("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'reservations_status_check'")
                .query(String.class).single();
        assertThat(def).contains("RESERVED").contains("COMMITTED").contains("RELEASED").contains("REJECTED");
    }

    @Test
    void tablesExistAndAreOwnedByInventorySvc() {
        List<String> tables = jdbc.sql(
                        "SELECT tablename FROM pg_tables WHERE schemaname = 'inventory' AND tableowner = 'inventory_svc' ORDER BY tablename")
                .query(String.class)
                .list();
        assertThat(tables).contains("stock", "reservations", "reservation_items", "processed_events", "outbox", "flyway_schema_history");
    }

    @Test
    void columnsMatchTheSpec() {
        assertThat(columns("stock")).containsExactly("sku:text:NO", "available:integer:NO", "updated_at:timestamp with time zone:NO");
        assertThat(columns("reservations")).containsExactly(
                "id:uuid:NO", "order_id:uuid:NO", "status:text:NO",
                "created_at:timestamp with time zone:NO", "updated_at:timestamp with time zone:NO");
        assertThat(columns("reservation_items")).containsExactly("reservation_id:uuid:NO", "sku:text:NO", "quantity:integer:NO");
        assertThat(columns("processed_events")).containsExactly("event_id:uuid:NO", "processed_at:timestamp with time zone:NO");
        assertThat(columns("outbox")).containsExactly(
                "seq:bigint:NO", "event_id:uuid:NO", "topic:text:NO", "msg_key:text:NO", "event_type:text:NO",
                "payload:json:NO", "created_at:timestamp with time zone:NO", "published_at:timestamp with time zone:YES",
                "failure_count:integer:NO", "quarantined_at:timestamp with time zone:YES"); // V3, Task 28
    }

    @Test
    void outboxSeqIsIdentityAndHasAPartialIndexOnUnpublishedRows() {
        assertThat(jdbc.sql("SELECT is_identity FROM information_schema.columns WHERE table_schema='inventory' AND table_name='outbox' AND column_name='seq'")
                .query(String.class).single()).isEqualTo("YES");
        String def = jdbc.sql("SELECT indexdef FROM pg_indexes WHERE schemaname='inventory' AND indexname='outbox_unpublished_seq_idx'")
                .query(String.class).single();
        assertThat(def).contains("(seq)").contains("WHERE (published_at IS NULL)");
    }

    @Test
    void checkConstraintsRejectBadRows() {
        String sku = TestData.sku();
        try {
            assertThatThrownBy(() -> jdbc.sql("INSERT INTO stock (sku, available) VALUES (:s, -1)").param("s", sku).update())
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(() -> jdbc.sql("INSERT INTO reservations (id, order_id, status) VALUES (:i, :o, 'PENDING')")
                    .param("i", UUID.randomUUID()).param("o", UUID.randomUUID()).update())
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(() -> jdbc.sql("INSERT INTO outbox (event_id, topic, msg_key, event_type, payload) VALUES (:e, 'orderflow.orders.v1', 'k', 'InventoryReserved', '{}')")
                    .param("e", UUID.randomUUID()).update())
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(() -> jdbc.sql("INSERT INTO outbox (event_id, topic, msg_key, event_type, payload) VALUES (:e, 'orderflow.inventory.v1', 'k', 'OrderCreated', '{}')")
                    .param("e", UUID.randomUUID()).update())
                    .isInstanceOf(DataIntegrityViolationException.class);
        } finally {
            TestData.deleteSkus(jdbc, sku);
        }
    }

    @Test
    void cannotReadAnotherServiceSchema() {
        // Spring wraps the PSQLException; the database's own message is on the root cause.
        assertThatThrownBy(() -> jdbc.sql("SELECT count(*) FROM orders.orders").query(Long.class).single())
                .rootCause()
                .hasMessageContaining("permission denied for schema orders");
    }

    private List<String> columns(String table) {
        return jdbc.sql("""
                        SELECT column_name || ':' || data_type || ':' || is_nullable FROM information_schema.columns
                         WHERE table_schema = 'inventory' AND table_name = :t ORDER BY ordinal_position
                        """)
                .param("t", table)
                .query(String.class)
                .list();
    }
}
