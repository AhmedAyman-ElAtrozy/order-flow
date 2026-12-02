package com.orderflow.inventory.messaging.out;

import com.orderflow.inventory.messaging.in.InventoryKafkaProperties;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;

/**
 * The relay's own Kafka producer (contracts/topics.md, "Producing"): acks=all, idempotent,
 * synchronous send, one record in flight. The partitioner is Kafka's default murmur2 on the key
 * (the orderId), the same hashing as the Orchestrator's franz-go producer (ADR-020).
 */
@Component
public class KafkaOutboxPublisher implements OutboxPublisher, DisposableBean {

    private final KafkaProducer<byte[], byte[]> producer;
    private final long sendTimeoutMs;

    public KafkaOutboxPublisher(InventoryKafkaProperties kafka, RelayProperties relay) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        p.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        // A send that cannot complete (broker down) fails within the timeout instead of hanging
        // the relay: metadata wait, request and total delivery are all bounded.
        int timeout = (int) relay.sendTimeoutMs();
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, timeout);
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Math.min(timeout, 10_000));
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Math.max(timeout, 10_000));
        this.producer = new KafkaProducer<>(p);
        this.sendTimeoutMs = Math.max(timeout, 10_000) + 5_000L;
    }

    @Override
    public void publish(String topic, byte[] key, byte[] value) throws Exception {
        producer.send(new ProducerRecord<>(topic, key, value)).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void destroy() {
        producer.close(Duration.ofSeconds(5));
    }
}
