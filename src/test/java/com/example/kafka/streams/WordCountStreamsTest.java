package com.example.kafka.streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WordCountStreamsTest {

    @Test
    void countsWordsAcrossInputLines() {
        String inputTopicName = "streams-plaintext-input";
        String outputTopicName = "streams-wordcount-output";
        Topology topology = WordCountStreamsExample.buildTopology(inputTopicName, outputTopicName);

        try (TopologyTestDriver driver =
                     new TopologyTestDriver(topology, WordCountStreamsExample.streamsProperties())) {
            TestInputTopic<String, String> input = driver.createInputTopic(
                    inputTopicName, Serdes.String().serializer(), Serdes.String().serializer());
            TestOutputTopic<String, Long> output = driver.createOutputTopic(
                    outputTopicName, Serdes.String().deserializer(), Serdes.Long().deserializer());

            input.pipeInput("key-1", "Hello Kafka Streams");
            input.pipeInput("key-2", "hello kafka");

            Map<String, Long> counts = output.readKeyValuesToMap();
            assertEquals(2L, counts.get("hello"));
            assertEquals(2L, counts.get("kafka"));
            assertEquals(1L, counts.get("streams"));
        }
    }
}
