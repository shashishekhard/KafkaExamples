package com.example.kafka;

import com.example.kafka.consumer.SimpleConsumerExample;
import com.example.kafka.producer.SimpleProducerExample;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SimpleProducerConsumerTest {

    @Test
    void producerSendsSyncAndAsyncWithHeader() throws Exception {
        try (MockProducer<String, String> mockProducer =
                     new MockProducer<>(true, new StringSerializer(), new StringSerializer())) {
            SimpleProducerExample.sendSync(mockProducer, "demo-events", "k1", "v1");
            SimpleProducerExample.sendAsyncWithHeader(
                    mockProducer, "demo-events", "k2", "v2", "source", "unit-test").get();

            List<ProducerRecord<String, String>> history = mockProducer.history();
            assertEquals(2, history.size());
            assertEquals("k1", history.get(0).key());
            assertEquals("v1", history.get(0).value());
            assertEquals("unit-test",
                    new String(history.get(1).headers().lastHeader("source").value(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void consumerPollsRecordsAndCommitsOffsets() {
        TopicPartition tp = new TopicPartition("demo-events", 0);
        try (MockConsumer<String, String> mockConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST)) {
            mockConsumer.assign(List.of(tp));
            mockConsumer.updateBeginningOffsets(Map.of(tp, 0L));
            mockConsumer.addRecord(new ConsumerRecord<>("demo-events", 0, 0L, "k1", "hello"));
            mockConsumer.addRecord(new ConsumerRecord<>("demo-events", 0, 1L, "k2", "kafka"));

            List<ConsumerRecord<String, String>> received =
                    SimpleConsumerExample.pollAndCommit(mockConsumer, Duration.ofMillis(100));

            assertEquals(2, received.size());
            assertEquals("hello", received.get(0).value());
            assertEquals("kafka", received.get(1).value());
            assertEquals(2L, mockConsumer.committed(java.util.Set.of(tp)).get(tp).offset());
        }
    }
}
