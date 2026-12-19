package com.example.kafka.serde;

import com.example.kafka.KafkaConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

public class CustomSerdeExample {

    private static final Logger log = LoggerFactory.getLogger(CustomSerdeExample.class);

    public static void main(String[] args) throws Exception {
        JsonSerde<OrderEvent> orderSerde = new JsonSerde<>(OrderEvent.class);

        try (Producer<String, OrderEvent> producer = new KafkaProducer<>(
                KafkaConfig.stringProducerProperties(), new StringSerializer(), orderSerde.serializer())) {
            OrderEvent order = new OrderEvent("ord-1001", "cust-42", new BigDecimal("149.99"), "CREATED");
            producer.send(new ProducerRecord<>(KafkaConfig.ORDERS_TOPIC, order.orderId(), order)).get();
            log.info("Produced order event: {}", order);
        }

        try (Consumer<String, OrderEvent> consumer = new KafkaConsumer<>(
                KafkaConfig.stringConsumerProperties("order-serde-group"),
                new StringDeserializer(),
                orderSerde.deserializer())) {
            consumer.subscribe(List.of(KafkaConfig.ORDERS_TOPIC));
            ConsumerRecords<String, OrderEvent> records = consumer.poll(Duration.ofSeconds(5));
            for (ConsumerRecord<String, OrderEvent> record : records) {
                log.info("Consumed order event -> key={} value={}", record.key(), record.value());
            }
            if (!records.isEmpty()) {
                consumer.commitSync();
            }
        }
    }
}
