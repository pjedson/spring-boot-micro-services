package com.example.orderservice.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;


import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        // acks=all + idempotence: don't drop events on broker hiccups.
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // Short token in the __TypeId__ header instead of our fully-qualified class name,
        // so downstream services don't need this service's classes on their classpath.
        config.put(JsonSerializer.TYPE_MAPPINGS, "OrderCreated:com.example.orderservice.kafka.event.OrderCreatedEvent");
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
/* 
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "order-service");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.*");
        // Map the "eventType" header (set by producers) to a concrete Java type,
        // so this service doesn't need payment-service's classes on its classpath.
        config.put(JsonDeserializer.TYPE_MAPPINGS,
                "PaymentCompleted:com.example.orderservice.kafka.event.PaymentCompletedEvent,"
                        + "PaymentFailed:com.example.orderservice.kafka.event.PaymentFailedEvent");
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        return new DefaultKafkaConsumerFactory<>(config);
    }
    */
@Bean
public ConsumerFactory<String, Object> consumerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    config.put(ConsumerConfig.GROUP_ID_CONFIG, "order-service");
    config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

    // Wrap the real deserializers so bad records are handled by the error
    // handler instead of crashing the listener container thread.
    config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
    config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
    config.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
    config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);

    config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.*");
    // payment-service's producer sets matching TYPE_MAPPINGS tokens in the
    // __TypeId__ header, so headers must stay enabled for these to resolve.
    config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);
    // One entry per token that can appear on any topic this service subscribes to
    // (payment.events, inventory.events, shipping.events). An unmapped token is treated
    // as a class name and fails deserialization.
    config.put(JsonDeserializer.TYPE_MAPPINGS,
            "PaymentCompleted:com.example.orderservice.kafka.event.PaymentCompletedEvent,"
                    + "PaymentFailed:com.example.orderservice.kafka.event.PaymentFailedEvent,"
                    + "InventoryReserved:com.example.orderservice.kafka.event.InventoryReservedEvent,"
                    + "InventoryReservationFailed:com.example.orderservice.kafka.event.InventoryReservationFailedEvent,"
                    + "ShippingScheduled:com.example.orderservice.kafka.event.ShippingScheduledEvent");
    return new DefaultKafkaConsumerFactory<>(config);
}
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        return factory;
    }
}
