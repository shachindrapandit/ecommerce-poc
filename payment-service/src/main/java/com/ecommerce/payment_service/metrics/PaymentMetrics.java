package com.ecommerce.payment_service.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class PaymentMetrics {

    private final Counter paymentSuccess;
    private final Counter paymentFailed;
    private final Counter paymentRetry;
    private final Counter paymentDlq;

    public PaymentMetrics(MeterRegistry registry) {

        paymentSuccess = Counter.builder("payments.success")
                .description("Successful Payments")
                .register(registry);

        paymentFailed = Counter.builder("payments.failed")
                .description("Failed Payments")
                .register(registry);

        paymentRetry = Counter.builder("payments.retry")
                .description("Payment Retries")
                .register(registry);

        paymentDlq = Counter.builder("payments.dlq")
                .description("Payments sent to DLQ")
                .register(registry);
    }

    public void success() {
        paymentSuccess.increment();
    }

    public void failed() {
        paymentFailed.increment();
    }

    public void retry() {
        paymentRetry.increment();
    }

    public void dlq() {
        paymentDlq.increment();
    }
}