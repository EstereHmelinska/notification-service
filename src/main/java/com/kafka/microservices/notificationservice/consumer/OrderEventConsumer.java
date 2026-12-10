package com.kafka.microservices.notificationservice.consumer;

import com.kafka.microservices.notificationservice.dto.OrderCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    @KafkaListener(topics = "order-created", groupId = "notification-service-group")
    public void consumeOrderCreatedEvent(OrderCreatedEvent orderCreatedEvent){
        log.info("""
                 New order notification received:
                 Email sent to customer with ID: {}
                 OrderId: {}
                 Product: {}
                 Quantity: {}""",
                orderCreatedEvent.customerId(),
                orderCreatedEvent.orderId(),
                orderCreatedEvent.product(),
                orderCreatedEvent.quantity());
    }
}
