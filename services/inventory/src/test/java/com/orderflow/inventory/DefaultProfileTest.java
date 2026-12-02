package com.orderflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.web.StockAdminController;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;

/** The app as it runs in production: default profile, real Postgres, real HTTP port. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DefaultProfileTest {

    @Value("${local.server.port}")
    int port;

    @Autowired
    ApplicationContext context;

    @Autowired
    Environment env;

    private final HttpClient http = HttpClient.newHttpClient();

    private HttpResponse<String> send(String method, String path, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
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
        HttpResponse<String> res = send("GET", "/actuator/health", null);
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
    void onlyHealthIsExposedOnActuator() throws Exception {
        assertThat(send("GET", "/actuator/env", null).statusCode()).isEqualTo(404);
        assertThat(send("GET", "/actuator/beans", null).statusCode()).isEqualTo(404);
    }
}
