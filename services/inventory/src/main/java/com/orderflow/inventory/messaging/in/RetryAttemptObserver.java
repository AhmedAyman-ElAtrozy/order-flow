package com.orderflow.inventory.messaging.in;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.stereotype.Component;

/**
 * Fan-out for retry notifications from the orders error handler. KafkaErrorConfig always logs each
 * attempt; extra observers (tests today, a metric later) can subscribe without replacing it.
 */
@Component
public class RetryAttemptObserver implements RetryListener {

    private final List<RetryListener> observers = new CopyOnWriteArrayList<>();

    public void subscribe(RetryListener listener) {
        observers.add(listener);
    }

    @Override
    public void failedDelivery(org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
        for (RetryListener l : observers) {
            l.failedDelivery(record, ex, deliveryAttempt);
        }
    }
}
