package com.example.kafka.producer;

import com.example.kafka.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

public class SimpleProducerExample {

    private static final Logger log = LoggerFactory.getLogger(SimpleProducerExample.class);

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        try (Producer<String, String> producer = new KafkaProducer<>(KafkaConfig.stringProducerProperties())) {
            RecordMetadata syncMeta = sendSync(producer, KafkaConfig.DEMO_TOPIC, "user-1", "Signed up");
            log.info("Sync send -> topic={} partition={} offset={}",
                    syncMeta.topic(), syncMeta.partition(), syncMeta.offset());

            for (int i = 1; i <= 5; i++) {
                String key = "user-" + (i % 3 + 1);
                String value = "Event #" + i;
                sendAsyncWithHeader(producer, KafkaConfig.DEMO_TOPIC, key, value, "source", "simple-producer");
            }

            producer.flush();
        }
    }

    public static RecordMetadata sendSync(
            Producer<String, String> producer, String topic, String key, String value)
            throws ExecutionException, InterruptedException {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        return producer.send(record).get();
    }

    public static Future<RecordMetadata> sendAsyncWithHeader(
            Producer<String, String> producer,
            String topic,
            String key,
            String value,
            String headerKey,
            String headerValue) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        record.headers().add(new RecordHeader(headerKey, headerValue.getBytes(StandardCharsets.UTF_8)));

        return producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send key={}", key, exception);
            } else {
                log.info("Async send -> key={} partition={} offset={}",
                        key, metadata.partition(), metadata.offset());
            }
        });
    }
}
