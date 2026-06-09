package com.ecommerce.payment_service.external;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import org.springframework.stereotype.Service;

@Service
public class ExternalPaymentGateway {

    @CircuitBreaker(
            name = "paymentGateway",
            fallbackMethod = "fallback"
    )
    public boolean processPayment(String orderId) {

        System.out.println(
                "Calling external payment provider for "
                        + orderId);

        // Simulate unstable provider

        if (Math.random() < 0.9) {
            throw new RuntimeException(
                    "Payment provider unavailable");
        }

        return true;
    }

    public boolean fallback(
            String orderId,
            Exception ex) {

        System.out.println(
                "Circuit Breaker fallback for order "
                        + orderId);

        return false;
    }
}