package com.ecommerce.order_service.service;

import com.ecommerce.order_service.entity.Order;
import com.ecommerce.order_service.repository.OrderRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;

@Service
public class OrderService {

    @Autowired
    private OrderRepository repository;

    /*
     * READ
     * Cache Aside Pattern
     */
    @Cacheable(value = "orders", key = "#orderId")
    public Order getOrder(String orderId) {

        System.out.println("========== CACHE MISS ==========");
        System.out.println("Fetching order from DATABASE: " + orderId);

        return repository.findById(orderId).orElse(null);
    }

    /*
     * UPDATE
     * Update DB + Refresh Cache
     */
    @CachePut(value = "orders", key = "#order.orderId")
    public Order updateOrder(Order order) {

        System.out.println("========== CACHE REFRESH ==========");
        System.out.println("Updating order in DATABASE and Redis");

        return repository.save(order);
    }

    /*
     * DELETE
     * Delete DB + Remove Cache
     */
    @CacheEvict(value = "orders", key = "#orderId")
    public void deleteOrder(String orderId) {

        System.out.println("========== CACHE EVICT ==========");
        System.out.println("Removing order from DATABASE and Redis");

        repository.deleteById(orderId);
    }
}