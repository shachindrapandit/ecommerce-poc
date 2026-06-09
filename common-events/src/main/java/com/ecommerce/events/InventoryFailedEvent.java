package com.ecommerce.events;

public class InventoryFailedEvent {

    private String orderId;

    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
}