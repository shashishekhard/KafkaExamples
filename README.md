# KafkaExamples

Java 17 + Maven usage examples for Apache Kafka covering topics, producers, consumers, transactions, custom JSON serialization, and Kafka Streams.

## Examples

| Example | Class | What it demonstrates |
| --- | --- | --- |
| Topic Admin | `com.example.kafka.admin.TopicAdminExample` | Creating, listing, and describing topics with `Admin` |
| Simple Producer | `com.example.kafka.producer.SimpleProducerExample` | Sync and async sends with callbacks, keys, headers, and idempotence |
| Transactional Producer | `com.example.kafka.producer.TransactionalProducerExample` | Atomic multi-record transactions (`beginTransaction` / `commitTransaction`) |
| Simple Consumer | `com.example.kafka.consumer.SimpleConsumerExample` | Consumer group polling, manual `commitSync`, and graceful `wakeup` shutdown |
| Manual Partition Consumer | `com.example.kafka.consumer.ManualPartitionConsumerExample` | Manual `assign`, `seekToBeginning`, and `read_committed` isolation |
| Custom JSON SerDe | `com.example.kafka.serde.CustomSerdeExample` | Producing and consuming typed `OrderEvent` records via `JsonSerde` |
| Kafka Streams Word Count | `com.example.kafka.streams.WordCountStreamsExample` | Stateful `KStream` word-count topology |

## Prerequisites

- Java 17+
- Maven 3.9+
- Docker (to run a local single-node KRaft Kafka broker)

## Run Unit Tests (No Broker Required)

```bash
mvn test
```

## Run Against Local Kafka

1. Start Kafka in KRaft mode:

   ```bash
   docker compose up -d
   ```

2. Create topics:

   ```bash
   mvn compile exec:java -Dexec.mainClass="com.example.kafka.admin.TopicAdminExample"
   ```

3. Run any producer, consumer, SerDe, or Streams example (override broker address with `KAFKA_BOOTSTRAP_SERVERS` if needed):

   ```bash
   mvn exec:java -Dexec.mainClass="com.example.kafka.producer.SimpleProducerExample"
   mvn exec:java -Dexec.mainClass="com.example.kafka.consumer.SimpleConsumerExample"
   mvn exec:java -Dexec.mainClass="com.example.kafka.producer.TransactionalProducerExample"
   mvn exec:java -Dexec.mainClass="com.example.kafka.consumer.ManualPartitionConsumerExample"
   mvn exec:java -Dexec.mainClass="com.example.kafka.serde.CustomSerdeExample"
   mvn exec:java -Dexec.mainClass="com.example.kafka.streams.WordCountStreamsExample"
   ```

4. Stop Kafka when finished:

   ```bash
   docker compose down
   ```
