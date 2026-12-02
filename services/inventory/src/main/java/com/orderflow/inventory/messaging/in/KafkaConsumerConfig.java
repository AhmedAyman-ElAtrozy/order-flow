package com.orderflow.inventory.messaging.in;

import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.DefaultErrorHandler;

/**
 * Consumer and DLQ producer for orderflow.orders.v1 (ADR-030).
 *
 * <ul>
 *   <li>{@code enable.auto.commit=false} and AckMode MANUAL_IMMEDIATE: the offset is committed
 *       only by the listener's {@code ack.acknowledge()}, synchronously, after the DB commit (rule 4).
 *   <li>Values are raw bytes, so a poison record is forwarded to the DLQ byte for byte.
 *   <li>Concurrency 3 = one thread per partition: records of one orderId (one key, one
 *       partition) are always handled by one thread, in order (rule 8).
 *   <li>The DLQ producer is idempotent with acks=all.
 * </ul>
 */
@Configuration
@EnableKafka
@EnableConfigurationProperties(InventoryKafkaProperties.class)
public class KafkaConsumerConfig {

    @Bean
    public ConsumerFactory<byte[], byte[]> ordersConsumerFactory(InventoryKafkaProperties props) {
        Map<String, Object> c = new HashMap<>();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers());
        c.put(ConsumerConfig.GROUP_ID_CONFIG, props.groupId());
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        // Small batches: a seek-back after a failure re-reads little.
        c.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
        // A record can be retried with up to 30 s back-off; stay well inside the poll interval.
        c.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000);
        c.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        return new DefaultKafkaConsumerFactory<>(c);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<byte[], byte[]> kafkaListenerContainerFactory(
            ConsumerFactory<byte[], byte[]> ordersConsumerFactory, DefaultErrorHandler ordersErrorHandler, InventoryKafkaProperties props) {
        ConcurrentKafkaListenerContainerFactory<byte[], byte[]> f = new ConcurrentKafkaListenerContainerFactory<>();
        f.setConsumerFactory(ordersConsumerFactory);
        f.setConcurrency(props.concurrency());
        f.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
        // Commit offsets synchronously, so "acknowledged" means "committed at the broker".
        f.getContainerProperties().setSyncCommits(true);
        f.setCommonErrorHandler(ordersErrorHandler);
        return f;
    }

    @Bean
    public ProducerFactory<byte[], byte[]> dlqProducerFactory(InventoryKafkaProperties props) {
        Map<String, Object> p = new HashMap<>();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        p.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        return new DefaultKafkaProducerFactory<>(p);
    }

    @Bean
    public KafkaTemplate<byte[], byte[]> dlqTemplate(ProducerFactory<byte[], byte[]> dlqProducerFactory) {
        return new KafkaTemplate<>(dlqProducerFactory);
    }
}
