package com.example.kafka.producer;

import com.example.kafka.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class TransactionalProducerExample {

    private static final Logger log = LoggerFactory.getLogger(TransactionalProducerExample.class);

    public static void main(String[] args) {
        Properties props = KafkaConfig.stringProducerProperties();
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "tx-producer-example-1");

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            producer.initTransactions();

            try {
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(KafkaConfig.DEMO_TOPIC, "tx-key-1", "debit:100"));
                producer.send(new ProducerRecord<>(KafkaConfig.DEMO_TOPIC, "tx-key-2", "credit:100"));
                producer.commitTransaction();
                log.info("Transaction committed atomically");
            } catch (KafkaException e) {
                log.error("Transaction failed; aborting", e);
                producer.abortTransaction();
            }
        }
    }
}
