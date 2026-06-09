package com.ecommerce.events;

public class PaymentCompletedEvent {
    private String orderId;

    public PaymentCompletedEvent() {}
    public PaymentCompletedEvent(String orderId) {
        this.orderId = orderId;
    }

    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
}