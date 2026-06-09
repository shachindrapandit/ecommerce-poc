package com.ecommerce.order_service.consumer;

import com.ecommerce.events.OrderCreatedEvent;
import com.ecommerce.events.PaymentFailedEvent;
import com.ecommerce.events.PaymentRefundEvent;
import com.ecommerce.order_service.entity.Order;
import com.ecommerce.order_service.metrics.OrderMetrics;
import com.ecommerce.order_service.repository.OrderRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentResultConsumer {

    @Autowired
    private OrderMetrics orderMetrics;

    private final OrderRepository orderRepository;

    public PaymentResultConsumer(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @KafkaListener(topics = "payment-success-events", groupId = "order-group")
    public void handleSuccess(OrderCreatedEvent event) {

        Order order = orderRepository.findById(event.getOrderId()).orElseThrow();

        order.setStatus("PAID");
        orderRepository.save(order);

        System.out.println("Order marked PAID: " + event.getOrderId());
    }

    @KafkaListener(topics = "payment-failed-events", groupId = "order-group")
    public void handleFailure(PaymentFailedEvent event) {

        Order order = orderRepository.findById(event.getOrderId()).orElseThrow();

        order.setStatus("FAILED");
        orderRepository.save(order);

        System.out.println("Order marked FAILED: " + event.getOrderId());
    }

    @KafkaListener(topics = "inventory-success-events", groupId = "order-group")
    public void handleInventory(OrderCreatedEvent event) {

        Order order = orderRepository.findById(event.getOrderId()).orElseThrow();

        order.setStatus("COMPLETED");
        orderRepository.save(order);

        orderMetrics.completed();

        System.out.println("Order COMPLETED: " + event.getOrderId());
    }

    @KafkaListener(topics = "payment-refund-events", groupId = "order-group")
    public void handleRefund(PaymentRefundEvent event) {

        Order order = orderRepository.findById(event.getOrderId()).orElseThrow();

        order.setStatus("CANCELLED");
        orderRepository.save(order);

        orderMetrics.cancelled();

        System.out.println("Order CANCELLED (refund done): " + event.getOrderId());
    }
}