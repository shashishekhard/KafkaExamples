package com.example.kafka.consumer;

import com.example.kafka.KafkaConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

public class SimpleConsumerExample {

    private static final Logger log = LoggerFactory.getLogger(SimpleConsumerExample.class);

    public static void main(String[] args) {
        String groupId = "simple-consumer-group";
        Consumer<String, String> consumer = new KafkaConsumer<>(KafkaConfig.stringConsumerProperties(groupId));

        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown requested; waking up consumer");
            consumer.wakeup();
            try {
                mainThread.join();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));

        try (consumer) {
            consumer.subscribe(List.of(KafkaConfig.DEMO_TOPIC));
            log.info("Subscribed to '{}' in group '{}'", KafkaConfig.DEMO_TOPIC, groupId);

            while (true) {
                pollAndCommit(consumer, Duration.ofMillis(500));
            }
        } catch (WakeupException e) {
            log.info("Consumer loop stopped cleanly");
        }
    }

    public static List<ConsumerRecord<String, String>> pollAndCommit(
            Consumer<String, String> consumer, Duration timeout) {
        ConsumerRecords<String, String> records = consumer.poll(timeout);
        List<ConsumerRecord<String, String>> processed = new ArrayList<>();

        for (ConsumerRecord<String, String> record : records) {
            log.info("Received -> topic={} partition={} offset={} key={} value={}",
                    record.topic(), record.partition(), record.offset(), record.key(), record.value());
            processed.add(record);
        }

        if (!processed.isEmpty()) {
            consumer.commitSync();
        }
        return processed;
    }
}
