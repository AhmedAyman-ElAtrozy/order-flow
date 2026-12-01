package com.orderflow.inventory.web;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.TestData;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;

/** The seed endpoint exists only in the "test" profile. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
class StockAdminControllerTest {

    @Value("${local.server.port}")
    int port;

    @Autowired
    JdbcClient jdbc;

    private final HttpClient http = HttpClient.newHttpClient();
    private final String sku = TestData.sku();

    @AfterEach
    void cleanUp() {
        TestData.deleteSkus(jdbc, sku);
    }

    private HttpResponse<String> send(String method, String path, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void putThenGet() throws Exception {
        assertThat(send("GET", "/test/stock/" + sku, null).statusCode()).isEqualTo(404);

        HttpResponse<String> put = send("PUT", "/test/stock/" + sku, "{\"available\":7}");
        assertThat(put.statusCode()).isEqualTo(200);

        HttpResponse<String> get = send("GET", "/test/stock/" + sku, null);
        assertThat(get.statusCode()).isEqualTo(200);
        assertThat(get.body()).contains("\"available\":7").contains("\"sku\":\"" + sku + "\"");
    }

    @Test
    void rejectsNegativeStockAndBadSku() throws Exception {
        assertThat(send("PUT", "/test/stock/" + sku, "{\"available\":-1}").statusCode()).isEqualTo(400);
        assertThat(send("PUT", "/test/stock/bad-sku", "{\"available\":1}").statusCode()).isEqualTo(400);
    }
}
