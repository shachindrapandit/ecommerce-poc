package com.ecommerce.inventory_service.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class InventoryMetrics {

    private final Counter inventoryReserved;
    private final Counter inventoryFailed;

    public InventoryMetrics(MeterRegistry registry) {

        inventoryReserved = Counter.builder("inventory.reserved")
                .description("Inventory Reserved")
                .register(registry);

        inventoryFailed = Counter.builder("inventory.failed")
                .description("Inventory Failed")
                .register(registry);
    }

    public void reserved() {
        inventoryReserved.increment();
    }

    public void failed() {
        inventoryFailed.increment();
    }
}