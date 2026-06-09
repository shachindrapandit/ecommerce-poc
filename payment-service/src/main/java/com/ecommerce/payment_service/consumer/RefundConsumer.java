package com.ecommerce.payment_service.consumer;

import com.ecommerce.events.InventoryFailedEvent;
import com.ecommerce.events.PaymentRefundEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class RefundConsumer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public RefundConsumer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(topics = "inventory-failed-events", groupId = "payment-group")
    public void handleRefund(InventoryFailedEvent event) {

        System.out.println("Refunding payment for order: " + event.getOrderId());

        PaymentRefundEvent refundEvent = new PaymentRefundEvent();
        refundEvent.setOrderId(event.getOrderId());

        kafkaTemplate.send("payment-refund-events", refundEvent);
    }
}