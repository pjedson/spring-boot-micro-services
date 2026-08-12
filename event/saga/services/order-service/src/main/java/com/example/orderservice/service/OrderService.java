package com.example.orderservice.service;

import com.example.orderservice.domain.Order;
import com.example.orderservice.kafka.OrderEventProducer;
import com.example.orderservice.kafka.event.OrderCreatedEvent;
import com.example.orderservice.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;

    /**
     * Phase 0: saves the order, then publishes the event as a separate step.
     * This has a known gap - the "dual write" problem: if the process crashes
     * between save() and publish(), the event is lost even though the order exists.
     * Phase 2 replaces this with the transactional outbox pattern (see blueprint doc).
     */
    @Transactional
    public Order createOrder(String customerId, String productSku, Integer quantity, BigDecimal amount) {
        Order order = orderRepository.save(Order.newOrder(customerId, productSku, quantity, amount));
        orderEventProducer.publishOrderCreated(OrderCreatedEvent.from(order));
        return order;
    }

    public Order getOrder(UUID id) {
        return orderRepository.findById(id)
                .orElseThrow(() -> new OrderNotFoundException(id));
    }

    public static class OrderNotFoundException extends RuntimeException {
        public OrderNotFoundException(UUID id) {
            super("Order not found: " + id);
        }
    }
}
