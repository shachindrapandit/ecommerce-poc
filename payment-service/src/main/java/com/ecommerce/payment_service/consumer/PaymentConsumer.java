package com.ecommerce.payment_service.consumer;

import com.ecommerce.events.OrderCreatedEvent;
import com.ecommerce.events.PaymentFailedEvent;
import com.ecommerce.payment_service.metrics.PaymentMetrics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import com.ecommerce.payment_service.external.ExternalPaymentGateway;

@Slf4j
@Component
public class PaymentConsumer {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private PaymentMetrics paymentMetrics;

    @Autowired
    private ExternalPaymentGateway gateway;

    @KafkaListener(topics = "order-events", groupId = "payment-group")
    public void consume(OrderCreatedEvent event) {

        System.out.println("Processing payment for order: " + event.getOrderId());

        // Simulate payment failure randomly
        boolean success =
                gateway.processPayment(
                        event.getOrderId());

        if (!success) {

            paymentMetrics.failed();

            System.out.println(
                    "Payment FAILED for order: "
                            + event.getOrderId());

            PaymentFailedEvent failedEvent =
                    new PaymentFailedEvent();

            failedEvent.setOrderId(
                    event.getOrderId());

            failedEvent.setReason(
                    "Circuit breaker fallback");

            failedEvent.setRetryCount(0);

            kafkaTemplate.send(
                    "payment-failed-events",
                    failedEvent);

            return;
        }

        System.out.println("Payment SUCCESS for order: " + event.getOrderId());

        // Business Metric
        paymentMetrics.success();

        kafkaTemplate.send("payment-success-events", event);
    }

    @KafkaListener(topics = "payment-failed-events", groupId = "retry-group")
    public void retry(PaymentFailedEvent event) {

        System.out.println(
                "Retry attempt " +
                        event.getRetryCount() +
                        " for order: " +
                        event.getOrderId()
        );

        // Business Metric
        paymentMetrics.retry();

        if (event.getRetryCount() >= 3) {

            System.out.println(
                    "Retries exhausted. Sending to DLQ: "
                            + event.getOrderId()
            );

            // Business Metric
            paymentMetrics.dlq();

            kafkaTemplate.send("payment-dlq", event);

            return;
        }

        // Increment retry count
        event.setRetryCount(event.getRetryCount() + 1);

        // Simulate retry success/failure
        boolean success =
                gateway.processPayment(
                        event.getOrderId());

        if (success) {

            System.out.println(
                    "Retry SUCCESS for order: "
                            + event.getOrderId()
            );

            paymentMetrics.success();

            OrderCreatedEvent successEvent =
                    new OrderCreatedEvent();

            successEvent.setOrderId(
                    event.getOrderId());

            kafkaTemplate.send(
                    "payment-success-events",
                    successEvent);

        } else {

            System.out.println(
                    "Retry FAILED again for order: "
                            + event.getOrderId()
            );

            kafkaTemplate.send(
                    "payment-failed-events",
                    event);
        }
    }

    @KafkaListener(topics = "payment-dlq", groupId = "dlq-group")
    public void handleDLQ(PaymentFailedEvent event) {

        System.out.println(
                "DLQ EVENT for order: "
                        + event.getOrderId()
        );
    }
}
