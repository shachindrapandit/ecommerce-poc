package com.ecommerce.inventory_service.consumer;

import com.ecommerce.events.InventoryFailedEvent;
import com.ecommerce.events.OrderCreatedEvent;
import com.ecommerce.inventory_service.metrics.InventoryMetrics;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.Set;

@Component
public class InventoryConsumer {

    @Autowired
    private InventoryMetrics inventoryMetrics;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    private Set<String> processedOrders = new HashSet<>();

    @KafkaListener(topics = "payment-success-events", groupId = "inventory-group")
    public void consume(OrderCreatedEvent event) {

        System.out.println("Processing inventory for order: " + event.getOrderId());

        inventoryMetrics.reserved();

        if (Math.random() < 0.2) {
            System.out.println("Inventory FAILED");

            InventoryFailedEvent failed = new InventoryFailedEvent();
            failed.setOrderId(event.getOrderId());

            inventoryMetrics.failed();

            kafkaTemplate.send("inventory-failed-events", failed);
            return;
        }

        System.out.println("Inventory reserved for order: " + event.getOrderId());
        inventoryMetrics.reserved();

        kafkaTemplate.send("inventory-success-events", event);    }
}