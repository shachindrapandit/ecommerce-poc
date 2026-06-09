package com.ecommerce.order_service.controller;

import com.ecommerce.events.OrderCreatedEvent;
import com.ecommerce.order_service.entity.Order;
import com.ecommerce.order_service.metrics.OrderMetrics;
import com.ecommerce.order_service.repository.OrderRepository;
import com.ecommerce.order_service.service.OrderService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {

    @Autowired
    private OrderService orderService;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private OrderMetrics orderMetrics;

    @PostMapping
    public String createOrder() {

        String orderId = UUID.randomUUID().toString();

        // SAVE TO DB
        Order order = new Order();
        order.setOrderId(orderId);
        order.setStatus("CREATED");
        orderRepository.save(order);

        orderMetrics.created();

        // publish event
        OrderCreatedEvent event = new OrderCreatedEvent();
        event.setOrderId(orderId);

        kafkaTemplate.send("order-events", event);

        return orderId;
    }

    @GetMapping("/{orderId}")
    public Order getOrder(@PathVariable String orderId) {

        return orderService.getOrder(orderId);
    }

    @PutMapping("/{orderId}")
    public Order updateOrder(
            @PathVariable String orderId,
            @RequestBody Order order) {

        order.setOrderId(orderId);

        return orderService.updateOrder(order);
    }

    @DeleteMapping("/{orderId}")
    public void deleteOrder(@PathVariable String orderId) {

        orderService.deleteOrder(orderId);
    }
}
