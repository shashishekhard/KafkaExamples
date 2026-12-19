package com.example.kafka.consumer;

import com.example.kafka.KafkaConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class ManualPartitionConsumerExample {

    private static final Logger log = LoggerFactory.getLogger(ManualPartitionConsumerExample.class);

    public static void main(String[] args) {
        Properties props = KafkaConfig.stringConsumerProperties("manual-partition-reader");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        TopicPartition partition0 = new TopicPartition(KafkaConfig.DEMO_TOPIC, 0);

        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.assign(List.of(partition0));
            consumer.seekToBeginning(List.of(partition0));
            log.info("Assigned {} and rewound to beginning", partition0);

            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(3));
            for (ConsumerRecord<String, String> record : records) {
                log.info("Partition {} offset {} -> key={} value={}",
                        record.partition(), record.offset(), record.key(), record.value());
            }
        }
    }
}
