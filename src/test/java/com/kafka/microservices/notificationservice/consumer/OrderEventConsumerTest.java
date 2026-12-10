package com.kafka.microservices.notificationservice.consumer;

import com.kafka.microservices.notificationservice.dto.OrderCreatedEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.annotation.KafkaListener;

import java.time.LocalDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(OutputCaptureExtension.class)
class OrderEventConsumerTest {

    private final OrderEventConsumer orderEventConsumer = new OrderEventConsumer();

    @Test
    void shouldLogOrderNotificationDetailsWhenOrderIsReceived(CapturedOutput output) {
        //Arrange
        UUID orderId = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");

        OrderCreatedEvent orderCreatedEvent = new OrderCreatedEvent(
                orderId,
                101L,
                "Laptop",
                2,
                LocalDateTime.of(2026, 12, 10, 15, 30));

        //Act
        orderEventConsumer.consumeOrderCreatedEvent(orderCreatedEvent);

        //Assert
        assertThat(output.getAll())
                .contains("New order notification received:")
                .contains("Email sent to customer with ID: 101")
                .contains("OrderId: " + orderId)
                .contains("Product: Laptop")
                .contains("Quantity: 2");
    }

    @Test
    void shouldListenToOrderCreatedTopicUsingNotificationServiceGroup() throws NoSuchMethodException {
        //Arrange
        var consumerMethod = OrderEventConsumer.class.getMethod(
                "consumeOrderCreatedEvent",
                OrderCreatedEvent.class);

        //Act
        KafkaListener kafkaListener = consumerMethod.getAnnotation(KafkaListener.class);

        //Assert
        assertThat(kafkaListener).isNotNull();
        assertThat(kafkaListener.topics()).containsExactly("order-created");
        assertThat(kafkaListener.groupId()).isEqualTo("notification-service-group");
    }
}