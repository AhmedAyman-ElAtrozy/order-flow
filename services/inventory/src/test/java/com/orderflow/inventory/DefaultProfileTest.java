package com.orderflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.web.StockAdminController;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;

/** The app as it runs in production: default profile, real Postgres, real HTTP port. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ExtendWith(OutputCaptureExtension.class)
class DefaultProfileTest {

    /**
     * Task 27 finding: the log timestamp is UTC with milliseconds, like the other three services,
     * so merged logs sort in time order (it was local time with an offset).
     */
    @Test
    void logLinesAreJsonWithAUtcTimestamp(CapturedOutput output) {
        String marker = "utc-timestamp-probe-" + java.util.UUID.randomUUID();
        LoggerFactory.getLogger(DefaultProfileTest.class).info(marker);
        String line = output.getOut().lines().filter(l -> l.contains(marker)).findFirst().orElseThrow();
        assertThat(line).startsWith("{").contains("\"service\":\"inventory\"").contains("\"message\":\"" + marker + "\"");
        assertThat(line).containsPattern("\"timestamp\":\"\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{3}Z\"");
        assertThat(line).doesNotContain("@timestamp");
    }

    @Value("${local.server.port}")
    int port;

    @Value("${local.management.port}")
    int managementPort;

    @Autowired
    ApplicationContext context;

    @Autowired
    Environment env;

    private final HttpClient http = HttpClient.newHttpClient();

    private HttpResponse<String> send(String method, String path, String body) throws Exception {
        return send(port, method, path, body);
    }

    private HttpResponse<String> send(int toPort, String method, String path, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + toPort + path))
                .header("Content-Type", "application/json");
        b.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void runsWithNoActiveProfile() {
        assertThat(env.getActiveProfiles()).isEmpty();
    }

    @Test
    void healthIsUp() throws Exception {
        HttpResponse<String> res = send(managementPort, "GET", "/actuator/health", null);
        assertThat(res.statusCode()).isEqualTo(200);
        assertThat(res.body()).contains("\"status\":\"UP\"");
    }

    @Test
    void testSeedEndpointDoesNotExistInTheDefaultProfile() throws Exception {
        assertThat(context.getBeanNamesForType(StockAdminController.class)).isEmpty();

        HttpResponse<String> put = send("PUT", "/test/stock/SKU-A1", "{\"available\":5}");
        HttpResponse<String> get = send("GET", "/test/stock/SKU-A1", null);
        assertThat(put.statusCode()).isEqualTo(404);
        assertThat(get.statusCode()).isEqualTo(404);

        assertThat(context.getBeanNamesForType(com.orderflow.inventory.web.ReservationAdminController.class)).isEmpty();
        assertThat(send("GET", "/test/reservations/" + java.util.UUID.randomUUID(), null).statusCode()).isEqualTo(404);
    }

    @Test
    void onlyHealthMetricsAndPrometheusAreExposedOnActuator() throws Exception {
        assertThat(send(managementPort, "GET", "/actuator/env", null).statusCode()).isEqualTo(404);
        assertThat(send(managementPort, "GET", "/actuator/beans", null).statusCode()).isEqualTo(404);
    }

    /** Task 27: Prometheus text on the management port only; the API port has no actuator at all (rule 17). */
    @Test
    void prometheusIsOnTheManagementPortOnly() throws Exception {
        HttpResponse<String> res = send(managementPort, "GET", "/actuator/prometheus", null);
        assertThat(res.statusCode()).isEqualTo(200);
        assertThat(res.headers().firstValue("Content-Type").orElse("")).startsWith("text/plain");
        assertThat(res.body())
                .contains("inventory_kafka_records_total{")
                .contains("inventory_dlq_forwards_total")
                .contains("inventory_relay_publish_errors_total")
                .contains("inventory_relay_leader")
                .contains("inventory_outbox_unpublished")
                .contains("inventory_outbox_oldest_unpublished_age_seconds")
                .contains("hikaricp_connections")
                .contains("jvm_memory_used_bytes")
                .contains("service=\"inventory\"");
        assertThat(send(port, "GET", "/actuator/prometheus", null).statusCode()).isEqualTo(404);
        assertThat(send(port, "GET", "/actuator/health", null).statusCode()).isEqualTo(404);
    }
}
