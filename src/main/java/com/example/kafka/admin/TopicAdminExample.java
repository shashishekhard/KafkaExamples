package com.example.kafka.admin;

import com.example.kafka.KafkaConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

public class TopicAdminExample {

    private static final Logger log = LoggerFactory.getLogger(TopicAdminExample.class);

    public static void main(String[] args) throws Exception {
        try (Admin admin = Admin.create(KafkaConfig.adminProperties())) {
            List<NewTopic> topics = List.of(
                    new NewTopic(KafkaConfig.DEMO_TOPIC, 3, (short) 1),
                    new NewTopic(KafkaConfig.ORDERS_TOPIC, 3, (short) 1),
                    new NewTopic(KafkaConfig.WORDCOUNT_INPUT_TOPIC, 3, (short) 1),
                    new NewTopic(KafkaConfig.WORDCOUNT_OUTPUT_TOPIC, 3, (short) 1)
            );

            createTopicsIfMissing(admin, topics);

            Set<String> existingTopics = admin.listTopics().names().get();
            log.info("Topics in cluster: {}", existingTopics);

            Map<String, TopicDescription> descriptions =
                    admin.describeTopics(List.of(KafkaConfig.DEMO_TOPIC)).allTopicNames().get();
            TopicDescription demoDesc = descriptions.get(KafkaConfig.DEMO_TOPIC);
            log.info("Topic '{}' has {} partition(s)", demoDesc.name(), demoDesc.partitions().size());
        }
    }

    public static void createTopicsIfMissing(Admin admin, List<NewTopic> topics)
            throws ExecutionException, InterruptedException {
        try {
            admin.createTopics(topics).all().get();
            log.info("Created {} topic(s)", topics.size());
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TopicExistsException) {
                log.info("One or more topics already exist; skipping creation");
            } else {
                throw e;
            }
        }
    }
}
