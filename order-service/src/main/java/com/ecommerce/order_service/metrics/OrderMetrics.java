package com.ecommerce.order_service.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class OrderMetrics {

    private final Counter ordersCreated;
    private final Counter ordersCompleted;
    private final Counter ordersCancelled;

    public OrderMetrics(MeterRegistry registry) {

        ordersCreated = Counter.builder("orders.created")
                .description("Orders Created")
                .register(registry);

        ordersCompleted = Counter.builder("orders.completed")
                .description("Orders Completed")
                .register(registry);

        ordersCancelled = Counter.builder("orders.cancelled")
                .description("Orders Cancelled")
                .register(registry);
    }

    public void created() {
        ordersCreated.increment();
    }

    public void completed() {
        ordersCompleted.increment();
    }

    public void cancelled() {
        ordersCancelled.increment();
    }
}