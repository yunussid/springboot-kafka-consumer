# Apache Kafka with Spring Boot - Complete Guide

A comprehensive guide covering Apache Kafka Producer & Consumer implementation with Spring Boot.

---

## 📑 Table of Contents

1. [Projects Overview](#-projects-overview)
2. [Architecture](#-architecture)
3. [Kafka Core Concepts](#-kafka-core-concepts)
4. [Bootstrap Server](#-what-is-bootstrap-server)
5. [Serialization & Deserialization](#-serialization--deserialization)
6. [Config Class Approach (Best Practice)](#-config-class-approach-best-practice)
7. [Producer Implementation](#-producer-implementation)
8. [Consumer Implementation](#-consumer-implementation)
9. [Sending to Specific Partitions](#-sending-to-specific-partitions)
10. [@KafkaListener Parameters](#-kafkalistener-parameters)
11. [Error Handling, Retry & Dead Letter Topic (DLT)](#-error-handling-retry--dead-letter-topic-dlt)
12. [Avro Schema & Schema Registry](#-avro-schema--schema-registry)
13. [API Endpoints](#-api-endpoints)
14. [Testing](#-testing)
15. [Quick Reference](#-quick-reference)

---

## 📁 Projects Overview

| Project | Port | Description |
|---------|------|-------------|
| `springboot-kafka-producer` | 9191 | Kafka Producer - JSON Serialization |
| `springboot-kafka-consumer` | 9292 | Kafka Consumer - JSON Deserialization |
| `springboot-kafka-avro-producer` | 9393 | Kafka Producer - Avro + Schema Registry |
| `springboot-kafka-avro-consumer` | 9494 | Kafka Consumer - Avro + Schema Registry |

---

## 🏗️ Architecture

```
┌─────────────────┐       ┌─────────────────┐       ┌─────────────────┐
│   REST Client   │──────▶│    Producer     │──────▶│   Kafka Broker  │
│   (API Call)    │       │   (Port 9191)   │       │  (Port 9092)    │
└─────────────────┘       └─────────────────┘       └────────┬────────┘
                                                             │
                          ┌─────────────────┐                │
                          │    Consumer     │◀───────────────┘
                          │   (Port 9292)   │
                          └─────────────────┘
```

---

## 📚 Kafka Core Concepts

### 1. Topic
A **topic** is a category/feed name to which messages are published. Think of it as a **folder** or **channel**.

```
Topic: my-topic
┌─────────────────────────────────────────┐
│  Message 1 │ Message 2 │ Message 3 │ ...│
└─────────────────────────────────────────┘
```

### 2. Partition
A topic is split into **partitions** for parallelism and scalability.

```
Topic: my-topic (3 partitions)
┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│ Partition 0 │  │ Partition 1 │  │ Partition 2 │
│ [0,1,2,3]   │  │ [0,1,2]     │  │ [0,1,2,3,4] │
└─────────────┘  └─────────────┘  └─────────────┘
```

### 3. Replica
**Replicas** are copies of partitions stored on different brokers for **fault tolerance**.

| Replicas | Meaning |
|----------|---------|
| `replicas(1)` | Only 1 copy - NO fault tolerance ❌ |
| `replicas(2)` | 2 copies - survives 1 broker failure ✅ |
| `replicas(3)` | 3 copies - survives 2 broker failures ✅✅ |

### 4. Consumer Group
A **group-id** organizes consumers to work as a team.

| Scenario | Behavior |
|----------|----------|
| **Same group-id** | Messages **split** among consumers (load balancing) |
| **Different group-id** | Each group gets **ALL** messages (broadcasting) |

### 5. Offset
Each message in a partition has a unique **offset** (sequential ID).

```
Partition 0: [offset:0, offset:1, offset:2, offset:3, ...]
```

---

## 🖥️ What is Bootstrap Server?

**Bootstrap Server** is the initial connection point to a Kafka cluster.

```
┌─────────────────────────────────────────────────────────────────────┐
│                         KAFKA CLUSTER                                │
├─────────────────────────────────────────────────────────────────────┤
│   ┌─────────────┐    ┌─────────────┐    ┌─────────────┐            │
│   │  Broker 1   │    │  Broker 2   │    │  Broker 3   │            │
│   │ :9092       │    │ :9093       │    │ :9094       │            │
│   └─────────────┘    └─────────────┘    └─────────────┘            │
│         ▲                                                           │
└─────────┼───────────────────────────────────────────────────────────┘
          │ 1. Connect to bootstrap server
          │ 2. Get list of all brokers
    ┌─────────────┐
    │  Producer/  │
    │  Consumer   │
    └─────────────┘
```

### Configuration:
```yaml
# Single broker (development)
spring.kafka.bootstrap-servers: localhost:9092

# Multiple brokers (production)
spring.kafka.bootstrap-servers: broker1:9092,broker2:9093,broker3:9094
```

---

## 🔄 Serialization & Deserialization

| Term | Definition |
|------|------------|
| **Serialization** | Converting Java object → bytes (Producer) |
| **Deserialization** | Converting bytes → Java object (Consumer) |

```
┌──────────────┐    Serialize    ┌─────────────┐    Deserialize    ┌──────────────┐
│ Java Object  │ ──────────────▶ │   Bytes     │ ────────────────▶ │ Java Object  │
│  (Customer)  │   (Producer)    │ (in Kafka)  │    (Consumer)     │  (Customer)  │
└──────────────┘                 └─────────────┘                   └──────────────┘
```

### Available Serializers:

| Serializer | Use Case |
|------------|----------|
| `StringSerializer` | Plain text messages |
| `JsonSerializer` | **Java objects → JSON** ✅ (We use this) |
| `AvroSerializer` | Schema-based (Confluent Schema Registry) |

---

## 🏆 Config Class Approach (Best Practice)

### ❌ application.yaml (Not Recommended)
```yaml
spring:
  kafka:
    producer:
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
```

### ✅ Config Class (Recommended)
```java
@Configuration
public class KafkaProducerConfig {
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }
}
```

### Why Config Class is Better?

| Aspect | application.yaml | Config Class |
|--------|------------------|--------------|
| **Type Safety** | ❌ Strings only | ✅ Compile-time checks |
| **IDE Support** | ❌ No autocomplete | ✅ Full autocomplete |
| **Refactoring** | ❌ Manual | ✅ Automatic |
| **Testing** | ❌ Harder | ✅ Easy to mock |

---

## 🚀 Producer Implementation

### Project Structure
```
springboot-kafka-producer/
├── src/main/java/com/kafkaPrac/kafka/
│   ├── KafkaProducerApplication.java
│   ├── config/
│   │   ├── KafkaProducerConfig.java    # Serializer config
│   │   └── KafkaTopicConfig.java       # Topic creation
│   ├── controller/
│   │   └── EventController.java        # REST endpoints
│   ├── dto/
│   │   └── Customer.java               # Data object
│   └── service/
│       └── KafkaMessagePublisher.java  # Publishing logic
└── src/main/resources/
    └── application.yaml
```

### KafkaProducerConfig.java

```java
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        return props;
    }

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        return new DefaultKafkaProducerFactory<>(producerConfigs());
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

### Producer Beans Explained:

| Bean | Purpose |
|------|---------|
| `producerConfigs()` | Configuration map (serializers, acks, retries) |
| `producerFactory()` | Creates Kafka producer instances |
| `kafkaTemplate()` | High-level API to send messages |

### Flow:
```
producerConfigs() → producerFactory() → kafkaTemplate() → Your Service
```

---

## 📥 Consumer Implementation

### Project Structure
```
springboot-kafka-consumer/
├── src/main/java/com/kafkaPrac/kafka/
│   ├── KafkaConsumerApplication.java
│   ├── config/
│   │   └── KafkaConsumerConfig.java    # Deserializer config
│   ├── consumer/
│   │   └── KafkaMessageConsumer.java   # @KafkaListener methods
│   └── dto/
│       └── Customer.java               # Data object
└── src/main/resources/
    └── application.yaml
```

### KafkaConsumerConfig.java

```java
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.consumer.group-id}")
    private String groupId;

    @Bean
    public Map<String, Object> consumerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, Customer.class.getName());
        return props;
    }

    @Bean
    public ConsumerFactory<String, Customer> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(consumerConfigs());
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Customer> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Customer> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);  // Match partition count
        return factory;
    }
}
```

### Consumer Beans Explained:

| Bean | Purpose |
|------|---------|
| `consumerConfigs()` | Configuration map (deserializers, group-id, trusted packages) |
| `consumerFactory()` | Creates Kafka consumer instances |
| `kafkaListenerContainerFactory()` | Creates containers for @KafkaListener with concurrency |

### What is `kafkaListenerContainerFactory`?

```
┌─────────────────────────────────────────────────────────────────┐
│              kafkaListenerContainerFactory                       │
├─────────────────────────────────────────────────────────────────┤
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐ │
│  │  Container 1    │  │  Container 2    │  │  Container 3    │ │
│  │  (Thread 1)     │  │  (Thread 2)     │  │  (Thread 3)     │ │
│  │  Partition 0    │  │  Partition 1    │  │  Partition 2    │ │
│  └────────┬────────┘  └────────┬────────┘  └────────┬────────┘ │
│           └──────────────┬─────────────────┘                   │
│                          ▼                                      │
│              @KafkaListener method                              │
└─────────────────────────────────────────────────────────────────┘
```

### Why Concurrency = 3?
```
If concurrency = 1:  One thread processes ALL partitions (slow)
If concurrency = 3:  Three threads, one per partition (fast)
If concurrency = 5:  Two threads sit idle (only 3 partitions)
```

**Rule:** `concurrency` should be ≤ number of partitions

---

## 🎯 Sending to Specific Partitions (Producer)

### KafkaTemplate.send() Methods:

| Method | Description |
|--------|-------------|
| `send(topic, value)` | Kafka decides partition |
| `send(topic, key, value)` | Partition based on key hash |
| `send(topic, partition, key, value)` | **YOU specify partition** |

### KafkaMessagePublisher.java

```java
@Service
public class KafkaMessagePublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    // Kafka decides partition
    public void sendCustomer(Customer customer) {
        kafkaTemplate.send("my-topic", customer);
    }

    // Send to SPECIFIC PARTITION
    public void sendCustomerToPartition(Customer customer, int partition) {
        kafkaTemplate.send("my-topic", partition, null, customer);
        //                  topic      partition  key   value
    }

    // Send with KEY to SPECIFIC PARTITION
    public void sendCustomerWithKeyToPartition(Customer customer, String key, int partition) {
        kafkaTemplate.send("my-topic", partition, key, customer);
    }
}
```

### EventController.java

```java
@RestController
@RequestMapping("/producer-app")
public class EventController {

    private final KafkaMessagePublisher kafkaMessagePublisher;

    // POST /producer-app/publish/customer
    @PostMapping("/publish/customer")
    public ResponseEntity<String> publishCustomer(@RequestBody Customer customer) {
        kafkaMessagePublisher.sendCustomer(customer);
        return ResponseEntity.ok("Customer published");
    }

    // POST /producer-app/publish/customer/partition/0
    @PostMapping("/publish/customer/partition/{partition}")
    public ResponseEntity<String> publishToPartition(
            @RequestBody Customer customer,
            @PathVariable int partition) {
        kafkaMessagePublisher.sendCustomerToPartition(customer, partition);
        return ResponseEntity.ok("Sent to partition " + partition);
    }

    // POST /producer-app/publish/customer/partition/1/key/customer-123
    @PostMapping("/publish/customer/partition/{partition}/key/{key}")
    public ResponseEntity<String> publishWithKeyToPartition(
            @RequestBody Customer customer,
            @PathVariable int partition,
            @PathVariable String key) {
        kafkaMessagePublisher.sendCustomerWithKeyToPartition(customer, key, partition);
        return ResponseEntity.ok("Sent with key to partition " + partition);
    }
}
```

---

## 📥 Consuming from Specific Partitions (Consumer)

Use `@TopicPartition` annotation to consume from specific partitions only.

### KafkaMessageConsumer.java

```java
@Service
public class KafkaMessageConsumer {

    // Consume from ALL partitions (default behavior)
    @KafkaListener(
            topics = "my-topic",
            groupId = "my-consumer-group",
            concurrency = "3"
    )
    public void consumeAll(ConsumerRecord<String, Customer> record) {
        log.info("Partition: {}, Value: {}", record.partition(), record.value());
    }

    // Consume from PARTITION 0 ONLY
    @KafkaListener(
            topicPartitions = @TopicPartition(
                    topic = "my-topic",
                    partitions = {"0"}
            ),
            groupId = "partition-0-group"
    )
    public void consumeFromPartition0(ConsumerRecord<String, Customer> record) {
        log.info("[PARTITION-0] Offset: {}, Value: {}", record.offset(), record.value());
    }

    // Consume from PARTITIONS 1 AND 2
    @KafkaListener(
            topicPartitions = @TopicPartition(
                    topic = "my-topic",
                    partitions = {"1", "2"}
            ),
            groupId = "partition-1-2-group"
    )
    public void consumeFromPartitions1And2(ConsumerRecord<String, Customer> record) {
        log.info("[PARTITION-1-2] Partition: {}, Value: {}", record.partition(), record.value());
    }
}
```

### @TopicPartition Options:

| Attribute | Description | Example |
|-----------|-------------|---------|
| `topic` | Topic name | `"my-topic"` |
| `partitions` | Array of partition numbers | `{"0", "1", "2"}` |
| `partitionOffsets` | Start from specific offset | `@PartitionOffset(partition = "0", initialOffset = "100")` |

### Consume from Specific Offset:

```java
@KafkaListener(
        topicPartitions = @TopicPartition(
                topic = "my-topic",
                partitionOffsets = {
                        @PartitionOffset(partition = "0", initialOffset = "0"),   // From beginning
                        @PartitionOffset(partition = "1", initialOffset = "100")  // From offset 100
                }
        ),
        groupId = "offset-specific-group"
)
public void consumeFromSpecificOffset(ConsumerRecord<String, Customer> record) {
    log.info("Partition: {}, Offset: {}", record.partition(), record.offset());
}
```

### Important Notes:

| Point | Description |
|-------|-------------|
| **Different groupId** | Use unique groupId to avoid conflicts with main consumer |
| **No concurrency** | Don't set concurrency when using specific partitions |
| **Manual assignment** | @TopicPartition bypasses consumer group rebalancing |

### Partition Assignment Flow:

```
┌─────────────────────────────────────────────────────────────────┐
│                         CONSUMER                                 │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  Option 1: topics = "my-topic"                                  │
│  ┌─────────┐                                                    │
│  │ Kafka   │ ──▶ Assigns partitions via consumer group          │
│  │ decides │     (rebalancing happens automatically)            │
│  └─────────┘                                                    │
│                                                                  │
│  Option 2: @TopicPartition(partitions = {"0", "1"})             │
│  ┌─────────┐                                                    │
│  │ YOU     │ ──▶ Manual assignment, no rebalancing              │
│  │ decide  │     (you control exactly which partitions)         │
│  └─────────┘                                                    │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

### Partition Selection Flow:

```
┌─────────────────────────────────────────────────────────────────┐
│                         PRODUCER                                 │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  Option 1: send(topic, value)                                   │
│            Kafka decides → Round-robin                          │
│                                                                  │
│  Option 2: send(topic, key, value)                              │
│            hash(key) % numPartitions = partition                │
│                                                                  │
│  Option 3: send(topic, partition, key, value)                   │
│            YOU specify partition directly                       │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

---

## 🎧 @KafkaListener Parameters

### Option 1: Using ConsumerRecord (Recommended)

```java
@KafkaListener(topics = "my-topic", groupId = "my-consumer-group")
public void consume(ConsumerRecord<String, Customer> record) {
    String topic = record.topic();           // Topic name
    int partition = record.partition();       // Partition number
    long offset = record.offset();            // Message offset
    String key = record.key();                // Message key
    Customer value = record.value();          // Deserialized value
    long timestamp = record.timestamp();      // Timestamp
}
```

### Option 2: Using @Header Annotations

```java
@KafkaListener(topics = "my-topic", groupId = "my-consumer-group")
public void consume(
        @Payload Customer customer,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
        @Header(KafkaHeaders.OFFSET) long offset,
        @Header(KafkaHeaders.RECEIVED_KEY) String key
) {
    // Process message
}
```

### Option 3: Simple - Just the Value

```java
@KafkaListener(topics = "my-topic", groupId = "my-consumer-group")
public void consume(Customer customer) {
    log.info("Received: {}", customer);
}
```

### Available Headers:

| Header | Type | Description |
|--------|------|-------------|
| `KafkaHeaders.RECEIVED_TOPIC` | String | Topic name |
| `KafkaHeaders.RECEIVED_PARTITION` | int | Partition number |
| `KafkaHeaders.OFFSET` | long | Message offset |
| `KafkaHeaders.RECEIVED_KEY` | String | Message key |
| `KafkaHeaders.RECEIVED_TIMESTAMP` | long | Timestamp |

### Listen to Specific Partitions:

```java
@KafkaListener(
    topicPartitions = @TopicPartition(
        topic = "my-topic",
        partitions = {"0", "1"}
    ),
    groupId = "my-consumer-group"
)
public void consumeFromSpecificPartitions(ConsumerRecord<String, Customer> record) {
    log.info("Partition: {}", record.partition());
}
```

### Listen to Multiple Topics:

```java
@KafkaListener(
    topics = {"my-topic", "order-topic", "payment-topic"},
    groupId = "my-consumer-group"
)
public void consumeFromMultipleTopics(ConsumerRecord<String, Customer> record) {
    log.info("Topic: {}", record.topic());
}
```

---

## 🔄 Error Handling, Retry & Dead Letter Topic (DLT)

### Why Do We Need Retry and DLT?

In real-world applications, message processing can fail due to:
- **Transient failures**: Database timeout, network issues, service unavailability
- **Permanent failures**: Invalid data, business rule violations, bugs

Without proper error handling, failed messages are **lost forever**. This is unacceptable for critical business data.

### Solution: Retry + Dead Letter Topic (DLT)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           MESSAGE FLOW WITH RETRY & DLT                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   Producer ──▶ Topic (my-topic) ──▶ Consumer                                │
│                                         │                                    │
│                                         ▼                                    │
│                                   ┌─────────────┐                           │
│                                   │  Process    │                           │
│                                   │  Message    │                           │
│                                   └──────┬──────┘                           │
│                                          │                                   │
│                           ┌──────────────┴──────────────┐                   │
│                           │                             │                    │
│                           ▼                             ▼                    │
│                     ┌─────────┐                  ┌─────────────┐            │
│                     │ SUCCESS │                  │   FAILED    │            │
│                     │  Done!  │                  │   Retry?    │            │
│                     └─────────┘                  └──────┬──────┘            │
│                                                         │                    │
│                                          ┌──────────────┴──────────────┐    │
│                                          │                             │     │
│                                          ▼                             ▼     │
│                                   ┌─────────────┐              ┌───────────┐│
│                                   │ Retry 1..N  │              │Retries    ││
│                                   │ with backoff│              │Exhausted  ││
│                                   └──────┬──────┘              └─────┬─────┘│
│                                          │                           │      │
│                                          ▼                           ▼      │
│                                   ┌─────────────┐         ┌────────────────┐│
│                                   │  SUCCESS    │         │  DLT Topic     ││
│                                   │   Done!     │         │ (my-topic-dlt) ││
│                                   └─────────────┘         └────────────────┘│
│                                                                    │        │
│                                                                    ▼        │
│                                                           ┌────────────────┐│
│                                                           │  @DltHandler   ││
│                                                           │  Log/Alert/    ││
│                                                           │  Store         ││
│                                                           └────────────────┘│
└─────────────────────────────────────────────────────────────────────────────┘
```

### Implementation with @RetryableTopic

Spring Kafka provides simple annotations for retry and DLT:

| Annotation | Purpose |
|------------|---------|
| `@RetryableTopic` | Configure retry attempts, backoff, DLT |
| `@DltHandler` | Handle messages that failed all retries |

### KafkaMessageConsumer.java

```java
@Service
public class KafkaMessageConsumer {

    /**
     * @RetryableTopic configuration:
     * - attempts = 4: Total 4 attempts (1 initial + 3 retries)
     * - backoff: Exponential backoff (1s → 2s → 4s)
     * - dltTopicSuffix: DLT named "my-topic-dlt"
     * - include: Only retry for RuntimeException
     */
    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 10000),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            dltTopicSuffix = "-dlt",
            include = {RuntimeException.class}
    )
    @KafkaListener(
            topics = "${app.kafka.topics.default}",
            groupId = "${app.kafka.consumer.group-id}",
            concurrency = "3"
    )
    public void consumeCustomer(ConsumerRecord<String, Customer> record) {
        Customer customer = record.value();
        log.info("Processing Customer: {}", customer);
        
        // If this throws exception → Retry kicks in
        processCustomer(customer);
    }

    /**
     * Dead Letter Topic Handler
     * Called automatically for messages that failed all retry attempts
     */
    @DltHandler
    public void handleDlt(ConsumerRecord<String, Customer> record,
                          @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                          @Header(KafkaHeaders.EXCEPTION_MESSAGE) String exceptionMessage) {
        log.error("DLT Handler - Topic: {}, Value: {}, Exception: {}", 
                topic, record.value(), exceptionMessage);
        
        // Recovery logic:
        // - Save to database for manual review
        // - Send alert (Slack, PagerDuty, email)
        // - Forward to another system
    }

    private void processCustomer(Customer customer) {
        // Example: Throw exception to trigger retry
        if (customer.getName().contains("FAIL")) {
            throw new RuntimeException("Processing failed for: " + customer.getName());
        }
        // Normal processing...
    }
}
```

### @RetryableTopic Parameters

| Parameter | Description | Example |
|-----------|-------------|---------|
| `attempts` | Total attempts (initial + retries) | `"4"` = 1 initial + 3 retries |
| `backoff` | Delay configuration | `@Backoff(delay=1000, multiplier=2.0)` |
| `dltTopicSuffix` | DLT topic suffix | `"-dlt"` → `my-topic-dlt` |
| `include` | Exceptions to retry | `{RuntimeException.class}` |
| `exclude` | Exceptions NOT to retry | `{ValidationException.class}` |
| `topicSuffixingStrategy` | How retry topics are named | `SUFFIX_WITH_INDEX_VALUE` |
| `autoCreateTopics` | Auto-create retry/DLT topics | `"true"` (default) |
| `retryTopicSuffix` | Suffix for retry topics | `"-retry"` (default) |

---

### 🎯 Include vs Exclude: Exception Filtering (IMPORTANT)

The `include` and `exclude` parameters control **which exceptions trigger a retry** and which go **directly to DLT**.

#### Why is this important?

Not all exceptions should be retried:
- **Transient errors** (network timeout, DB connection) → **RETRY** ✅
- **Permanent errors** (validation failed, invalid data) → **SKIP RETRY, GO TO DLT** ❌

#### Using `include` - Whitelist Approach

Only retry for **specified exceptions**. All other exceptions go directly to DLT.

```java
@RetryableTopic(
        attempts = "4",
        backoff = @Backoff(delay = 1000, multiplier = 2.0),
        include = {
            RuntimeException.class,           // Retry for RuntimeException
            DatabaseException.class,          // Retry for DB errors
            ServiceUnavailableException.class // Retry for service errors
        }
)
@KafkaListener(topics = "my-topic", groupId = "my-group")
public void consume(ConsumerRecord<String, Customer> record) {
    // If RuntimeException thrown → RETRY
    // If ValidationException thrown → DIRECTLY TO DLT (not in include list)
}
```

#### Using `exclude` - Blacklist Approach

Retry for **all exceptions EXCEPT** the specified ones.

```java
@RetryableTopic(
        attempts = "4",
        backoff = @Backoff(delay = 1000, multiplier = 2.0),
        exclude = {
            ValidationException.class,        // DON'T retry - invalid data
            IllegalArgumentException.class,   // DON'T retry - bad input
            NullPointerException.class        // DON'T retry - programming error
        }
)
@KafkaListener(topics = "my-topic", groupId = "my-group")
public void consume(ConsumerRecord<String, Customer> record) {
    // If ValidationException thrown → DIRECTLY TO DLT
    // If DatabaseException thrown → RETRY (not in exclude list)
}
```

#### Include vs Exclude Decision Table

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        INCLUDE vs EXCLUDE                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  include = {A, B}                    exclude = {X, Y}                       │
│  ┌─────────────────┐                 ┌─────────────────┐                    │
│  │ Exception A  ───┼──▶ RETRY        │ Exception X  ───┼──▶ DLT (no retry)  │
│  │ Exception B  ───┼──▶ RETRY        │ Exception Y  ───┼──▶ DLT (no retry)  │
│  │ Exception C  ───┼──▶ DLT          │ Exception Z  ───┼──▶ RETRY           │
│  │ Exception D  ───┼──▶ DLT          │ Exception W  ───┼──▶ RETRY           │
│  └─────────────────┘                 └─────────────────┘                    │
│                                                                              │
│  "Only retry these"                  "Retry everything except these"        │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

#### Common Exception Categories

| Exception Type | Should Retry? | Reason |
|----------------|---------------|--------|
| `RuntimeException` | ✅ Yes | General errors, often transient |
| `DatabaseException` | ✅ Yes | DB might be temporarily down |
| `TimeoutException` | ✅ Yes | Network latency, will recover |
| `ServiceUnavailableException` | ✅ Yes | Downstream service restarting |
| `ValidationException` | ❌ No | Data is invalid, retry won't help |
| `IllegalArgumentException` | ❌ No | Bad input, needs fixing |
| `NullPointerException` | ❌ No | Code bug, needs fix |
| `DeserializationException` | ❌ No | Message format wrong |

#### Real-World Example

```java
// Custom exceptions for your domain
public class TransientException extends RuntimeException { }
public class PermanentException extends RuntimeException { }
public class ValidationException extends RuntimeException { }
public class ExternalServiceException extends RuntimeException { }

@RetryableTopic(
        attempts = "4",
        backoff = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 10000),
        // INCLUDE: Only retry these (transient errors)
        include = {
            TransientException.class,
            ExternalServiceException.class
        },
        // OR use EXCLUDE: Retry everything except these (permanent errors)
        // exclude = {
        //     ValidationException.class,
        //     PermanentException.class
        // }
        dltTopicSuffix = "-dlt"
)
@KafkaListener(topics = "my-topic", groupId = "my-group")
public void consume(ConsumerRecord<String, Customer> record) {
    Customer customer = record.value();
    
    // Validation error → No retry, go directly to DLT
    if (customer.getEmail() == null) {
        throw new ValidationException("Email is required");
    }
    
    // External service call - might fail temporarily
    try {
        externalService.process(customer);
    } catch (Exception e) {
        // Wrap in TransientException to trigger retry
        throw new TransientException("External service failed", e);
    }
}
```

#### ⚠️ Important Notes

| Note | Description |
|------|-------------|
| **Don't use both** | Using both `include` and `exclude` together is confusing - pick one |
| **Default behavior** | If neither specified, ALL exceptions trigger retry |
| **Inheritance** | Subclasses of included/excluded exceptions follow same rule |
| **Be specific** | Use specific exceptions, not just `Exception.class` |

---

### @Backoff Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `delay` | Initial delay (ms) | 1000 |
| `multiplier` | Exponential multiplier | 2.0 |
| `maxDelay` | Maximum delay cap (ms) | - |

### Retry Timing Example

With `attempts=4`, `delay=1000ms`, `multiplier=2.0`:

```
┌───────────────┬──────────────┬─────────────────────┐
│   Attempt     │   Delay      │   Topic             │
├───────────────┼──────────────┼─────────────────────┤
│ 1 (initial)   │ Immediate    │ my-topic            │
│ 2 (retry 1)   │ 1 second     │ my-topic-retry-0    │
│ 3 (retry 2)   │ 2 seconds    │ my-topic-retry-1    │
│ 4 (retry 3)   │ 4 seconds    │ my-topic-retry-2    │
│ FAILED        │ -            │ my-topic-dlt        │
└───────────────┴──────────────┴─────────────────────┘
```

### Topics Created Automatically

When using `@RetryableTopic`, Spring Kafka automatically creates:

```
my-topic           ← Main topic
my-topic-retry-0   ← Retry attempt 1
my-topic-retry-1   ← Retry attempt 2  
my-topic-retry-2   ← Retry attempt 3
my-topic-dlt       ← Dead Letter Topic (final destination for failures)
```

### DLT Use Cases

| Use Case | Implementation |
|----------|----------------|
| **Monitoring** | Log failed messages for debugging |
| **Alerting** | Send Slack/PagerDuty notification |
| **Storage** | Save to database for manual review |
| **Reprocessing** | Batch reprocess fixed messages later |
| **Analytics** | Track failure patterns |

### DLT Headers Available

```java
@DltHandler
public void handleDlt(ConsumerRecord<String, Customer> record,
                      @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                      @Header(KafkaHeaders.EXCEPTION_MESSAGE) String exceptionMessage,
                      @Header(KafkaHeaders.EXCEPTION_STACKTRACE) String stackTrace,
                      @Header(KafkaHeaders.ORIGINAL_TOPIC) String originalTopic) {
    // Access all failure details
}
```

### Required Configuration

For `@RetryableTopic` to work, you need a `KafkaTemplate` bean:

```java
@Configuration
public class KafkaConsumerConfig {
    
    // ... consumer config ...

    // Required for @RetryableTopic to publish to retry/DLT topics
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
    
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }
}
```

### Testing Retry & DLT

```bash
# Send message that will SUCCEED
curl -X POST http://localhost:9191/producer-app/publish/customer \
  -H "Content-Type: application/json" \
  -d '{"id": 1, "name": "John", "email": "john@test.com", "contactNo": "123"}'

# Send message that will FAIL and go to DLT
curl -X POST http://localhost:9191/producer-app/publish/customer \
  -H "Content-Type: application/json" \
  -d '{"id": 2, "name": "FAIL_Customer", "email": "fail@test.com", "contactNo": "456"}'
```

### Expected Logs for Failed Message

```
INFO  - Processing Customer: Customer{id=2, name='FAIL_Customer'...}
ERROR - Processing FAILED for customer: FAIL_Customer - Triggering retry...

INFO  - Processing Customer: Customer{id=2, name='FAIL_Customer'...}  (Retry 1)
ERROR - Processing FAILED for customer: FAIL_Customer - Triggering retry...

INFO  - Processing Customer: Customer{id=2, name='FAIL_Customer'...}  (Retry 2)
ERROR - Processing FAILED for customer: FAIL_Customer - Triggering retry...

INFO  - Processing Customer: Customer{id=2, name='FAIL_Customer'...}  (Retry 3)
ERROR - Processing FAILED for customer: FAIL_Customer - Triggering retry...

ERROR - ╔══════════════════════════════════════════════════════════════╗
ERROR - ║              DLT HANDLER - FAILED MESSAGE                    ║
ERROR - ╠══════════════════════════════════════════════════════════════╣
ERROR - ║ Topic     : my-topic-dlt
ERROR - ║ Value     : Customer{id=2, name='FAIL_Customer'...}
ERROR - ║ Exception : Simulated failure for: FAIL_Customer
ERROR - ╚══════════════════════════════════════════════════════════════╝
```

### Summary

| Component | Purpose |
|-----------|---------|
| `@RetryableTopic` | Configure retry attempts and backoff |
| `@Backoff` | Configure delay timing |
| `@DltHandler` | Process failed messages after retries exhausted |
| Retry Topics | Automatic intermediate topics for retries |
| DLT | Final destination for unrecoverable messages |

### Key Benefits

✅ **No Data Loss** - Failed messages captured in DLT  
✅ **Automatic Retry** - Transient failures self-heal  
✅ **Exponential Backoff** - Prevents overwhelming failed services  
✅ **Simple Annotations** - No complex error handler code  
✅ **Monitoring Ready** - DLT provides visibility into failures  

---

## 📦 Avro Schema & Schema Registry

### The Problem: Schema Evolution

In real-world applications, data structures change over time:

```
Version 1: Employee { id, name, email }
Version 2: Employee { id, name, email, department }      ← New field added
Version 3: Employee { id, name, email, department, salary, phoneNumber }
```

**What happens with JSON serialization?**
- Consumer expects `{ id, name, email }`
- Producer sends `{ id, name, email, department }`
- ❌ **Consumer breaks!** - Doesn't know about `department` field

**Solutions:**
1. ❌ Create new producer & consumer for each change → **Not feasible**
2. ✅ Use **Avro Schema** + **Schema Registry** → **Schema Evolution!**

### What is Avro?

**Apache Avro** is a data serialization system that provides:
- **Schema definition** - Contract between producer and consumer
- **Binary encoding** - Compact and fast
- **Schema evolution** - Add/remove fields without breaking consumers

### What is Schema Registry?

**Schema Registry** is a central repository that:
- **Stores** all versions of schemas
- **Validates** schema compatibility
- **Provides** schemas to consumers for deserialization

### Architecture with Avro & Schema Registry

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    AVRO + SCHEMA REGISTRY FLOW                               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│                         ┌─────────────────────┐                             │
│                         │  SCHEMA REGISTRY    │                             │
│                         │   (Port 8081)       │                             │
│                         │                     │                             │
│                         │  employee-v1        │                             │
│                         │  employee-v2        │                             │
│                         │  employee-v3        │                             │
│                         └──────────┬──────────┘                             │
│                                    │                                         │
│              ┌─────────────────────┼─────────────────────┐                  │
│              │                     │                     │                   │
│              ▼                     │                     ▼                   │
│   ┌─────────────────────┐          │          ┌─────────────────────┐       │
│   │     PRODUCER        │          │          │     CONSUMER        │       │
│   │                     │          │          │                     │       │
│   │ 1. Create Employee  │          │          │ 4. Fetch schema     │       │
│   │ 2. Serialize (Avro) │          │          │ 5. Deserialize      │       │
│   │ 3. Register schema ─┼──────────┘          │ 6. Get Employee     │       │
│   └──────────┬──────────┘                     └──────────▲──────────┘       │
│              │                                           │                   │
│              │         ┌─────────────────────┐          │                   │
│              └────────▶│   KAFKA BROKER      │──────────┘                   │
│                        │   (Port 9092)       │                              │
│                        │   employee-topic    │                              │
│                        │   (binary data)     │                              │
│                        └─────────────────────┘                              │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### How It Works - Step by Step

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         AVRO SERIALIZATION FLOW                              │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  1. DEFINE SCHEMA (employee.avsc)                                           │
│     {                                                                        │
│       "type": "record",                                                      │
│       "name": "Employee",                                                    │
│       "fields": [                                                            │
│         {"name": "id", "type": "int"},                                      │
│         {"name": "name", "type": "string"},                                 │
│         {"name": "email", "type": "string"}                                 │
│       ]                                                                      │
│     }                                                                        │
│                                                                              │
│  2. GENERATE JAVA CLASS (Avro Maven Plugin)                                 │
│     employee.avsc ──▶ avro-maven-plugin ──▶ Employee.java                   │
│                                                                              │
│  3. PRODUCER SERIALIZES                                                      │
│     Employee obj ──▶ KafkaAvroSerializer ──▶ Schema Registry ──▶ Kafka     │
│                           │                        │                         │
│                           │                        ▼                         │
│                           │               Register & store schema            │
│                           ▼                                                  │
│                    Binary data (compact)                                     │
│                                                                              │
│  4. CONSUMER DESERIALIZES                                                    │
│     Kafka ──▶ KafkaAvroDeserializer ──▶ Schema Registry ──▶ Employee obj   │
│                       │                        │                             │
│                       │                        ▼                             │
│                       │               Fetch schema to decode                 │
│                       ▼                                                      │
│                Type-safe Employee object                                     │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Project Setup

#### 1. Avro Schema File (employee.avsc)

```json
{
  "type": "record",
  "name": "Employee",
  "namespace": "com.kafkaPrac.kafka.avro",
  "doc": "Avro schema for Employee",
  "fields": [
    {
      "name": "id",
      "type": "int",
      "doc": "Unique employee identifier"
    },
    {
      "name": "name",
      "type": "string",
      "doc": "Employee full name"
    },
    {
      "name": "email",
      "type": "string",
      "doc": "Employee email address"
    },
    {
      "name": "department",
      "type": "string",
      "doc": "Department name"
    },
    {
      "name": "salary",
      "type": "double",
      "doc": "Employee salary"
    },
    {
      "name": "phoneNumber",
      "type": ["null", "string"],
      "default": null,
      "doc": "Optional phone number"
    },
    {
      "name": "address",
      "type": ["null", "string"],
      "default": null,
      "doc": "Optional address"
    }
  ]
}
```

#### 2. Maven Dependencies (pom.xml)

```xml
<!-- Confluent Repository -->
<repositories>
    <repository>
        <id>confluent</id>
        <url>https://packages.confluent.io/maven/</url>
    </repository>
</repositories>

<dependencies>
    <!-- Apache Avro -->
    <dependency>
        <groupId>org.apache.avro</groupId>
        <artifactId>avro</artifactId>
        <version>1.11.3</version>
    </dependency>

    <!-- Confluent Kafka Avro Serializer -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-avro-serializer</artifactId>
        <version>7.5.0</version>
    </dependency>
</dependencies>

<!-- Avro Maven Plugin - Generates Java classes from .avsc -->
<plugin>
    <groupId>org.apache.avro</groupId>
    <artifactId>avro-maven-plugin</artifactId>
    <version>1.11.3</version>
    <executions>
        <execution>
            <phase>generate-sources</phase>
            <goals>
                <goal>schema</goal>
            </goals>
            <configuration>
                <sourceDirectory>${project.basedir}/src/main/avro</sourceDirectory>
                <outputDirectory>${project.basedir}/src/main/java</outputDirectory>
            </configuration>
        </execution>
    </executions>
</plugin>
```

#### 3. Producer Configuration

```java
@Configuration
public class KafkaAvroProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        
        // Avro Serializer
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        
        // Schema Registry URL
        props.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        
        // Auto-register schemas
        props.put(KafkaAvroSerializerConfig.AUTO_REGISTER_SCHEMAS, true);
        
        return props;
    }
}
```

#### 4. Consumer Configuration

```java
@Configuration
public class KafkaAvroConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public Map<String, Object> consumerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        
        // Avro Deserializer
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        
        // Schema Registry URL
        props.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        
        // Return specific Avro class instead of GenericRecord
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        
        return props;
    }
}
```

### Schema Evolution - Compatibility Types

Schema Registry enforces compatibility rules when schemas change:

| Compatibility Type | Description | Allowed Changes |
|--------------------|-------------|-----------------|
| **BACKWARD** | New schema can read old data | Add optional fields, remove fields |
| **FORWARD** | Old schema can read new data | Remove optional fields, add fields |
| **FULL** | Both backward and forward | Add/remove optional fields only |
| **NONE** | No compatibility checks | Any change (not recommended) |

### Schema Evolution Example

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         SCHEMA EVOLUTION EXAMPLE                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  Version 1 (Initial):                                                        │
│  {                                                                           │
│    "fields": [                                                               │
│      {"name": "id", "type": "int"},                                         │
│      {"name": "name", "type": "string"},                                    │
│      {"name": "email", "type": "string"}                                    │
│    ]                                                                         │
│  }                                                                           │
│                                                                              │
│  Version 2 (Add optional field - BACKWARD COMPATIBLE):                      │
│  {                                                                           │
│    "fields": [                                                               │
│      {"name": "id", "type": "int"},                                         │
│      {"name": "name", "type": "string"},                                    │
│      {"name": "email", "type": "string"},                                   │
│      {"name": "department", "type": ["null", "string"], "default": null} ← NEW │
│    ]                                                                         │
│  }                                                                           │
│                                                                              │
│  ✅ Old consumer can read new data (department = null)                      │
│  ✅ New consumer can read old data (department defaults to null)            │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Optional vs Required Fields

| Field Type | Syntax | Default | Evolution |
|------------|--------|---------|-----------|
| **Required** | `"type": "string"` | None | ❌ Cannot add to existing schema |
| **Optional** | `"type": ["null", "string"]` | `"default": null` | ✅ Can add anytime |

```json
// Required field - CANNOT be added later
{"name": "id", "type": "int"}

// Optional field - CAN be added later (backward compatible)
{"name": "phoneNumber", "type": ["null", "string"], "default": null}
```

### 🚀 Infrastructure Setup (IMPORTANT!)

Just like Kafka Broker needs `bootstrap-servers`, Schema Registry needs its own URL configuration.

**Two services must be running (KRaft mode - No Zookeeper needed!):**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    REQUIRED INFRASTRUCTURE (KRaft Mode)                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   ┌─────────────────────────────┐    ┌─────────────────┐                   │
│   │      KAFKA BROKER           │    │ SCHEMA REGISTRY │                   │
│   │       Port: 9092            │◀───│   Port: 8081    │                   │
│   │                             │    │                 │                   │
│   │  KRaft Mode (built-in       │    │ Schema storage  │                   │
│   │  consensus - No Zookeeper!) │    │ for Avro        │                   │
│   └─────────────────────────────┘    └─────────────────┘                   │
│                   │                           │                             │
│                   ▼                           ▼                             │
│          ┌─────────────────────────────────────────────┐                   │
│          │         APPLICATION CONFIG                  │                   │
│          │                                             │                   │
│          │  bootstrap-servers: localhost:9092          │                   │
│          │  schema.registry.url: http://localhost:8081 │                   │
│          └─────────────────────────────────────────────┘                   │
│                                                                              │
│   NOTE: Kafka 3.x+ uses KRaft mode - Zookeeper is NO LONGER required!       │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

#### What is KRaft?

**KRaft (Kafka Raft)** is Kafka's built-in consensus protocol that replaces Zookeeper:

| Aspect | Old (Zookeeper) | New (KRaft) |
|--------|-----------------|-------------|
| **Services** | Zookeeper + Kafka | Kafka only |
| **Consensus** | External (Zookeeper) | Built-in (Raft protocol) |
| **Complexity** | Higher (2 systems) | Lower (1 system) |
| **Performance** | Good | Better |
| **Kafka Version** | < 3.x | 3.x+ |

#### application.yaml Configuration

```yaml
# Kafka Broker Configuration
spring:
  kafka:
    bootstrap-servers: localhost:9092    # ← Kafka Broker URL

# Schema Registry Configuration (required for Avro)
schema:
  registry:
    url: http://localhost:8081           # ← Schema Registry URL
```

#### Comparison: JSON vs Avro Infrastructure

| Component | JSON Serialization | Avro Serialization |
|-----------|-------------------|-------------------|
| Kafka Broker | ✅ Required (9092) | ✅ Required (9092) |
| Schema Registry | ❌ Not needed | ✅ **Required (8081)** |
| Zookeeper | ❌ Not needed (KRaft) | ❌ Not needed (KRaft) |

### Running with Docker Compose (KRaft Mode)

Create a `docker-compose.yml` file to start all required services:

```yaml
version: '3.8'

services:
  # Kafka Broker with KRaft mode (No Zookeeper needed!)
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      # KRaft Settings
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:29093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      
      # Listener Configuration
      KAFKA_LISTENERS: PLAINTEXT://kafka:29092,CONTROLLER://kafka:29093,PLAINTEXT_HOST://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      
      # Cluster Settings
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
      
      # KRaft Cluster ID
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk

  # Schema Registry - Required for Avro serialization
  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    container_name: schema-registry
    depends_on:
      - kafka
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:29092
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
```

#### Start All Services

```bash
# Start all services (Kafka with KRaft + Schema Registry)
docker-compose up -d

# Verify services are running
docker-compose ps

# Check Schema Registry is healthy
curl http://localhost:8081/subjects
# Should return: []

# View logs
docker-compose logs -f schema-registry
```

#### Stop Services

```bash
docker-compose down
```

### Testing Avro Producer & Consumer

```bash
# Start services
docker-compose up -d

# Start Avro Producer (port 9393)
cd springboot-kafka-avro-producer && mvn spring-boot:run

# Start Avro Consumer (port 9494)
cd springboot-kafka-avro-consumer && mvn spring-boot:run

# Send Employee with Avro
curl -X POST http://localhost:9393/avro-producer/employee \
  -H "Content-Type: application/json" \
  -d '{
    "id": 1,
    "name": "John Doe",
    "email": "john@company.com",
    "department": "Engineering",
    "salary": 75000.00,
    "phoneNumber": "+1-555-0123",
    "address": "123 Main St"
  }'

# Send minimal Employee (only required fields)
curl -X POST http://localhost:9393/avro-producer/employee/minimal \
  -H "Content-Type: application/json" \
  -d '{
    "id": 2,
    "name": "Jane Doe",
    "email": "jane@company.com",
    "department": "HR",
    "salary": 65000.00
  }'
```

### Schema Registry REST API

```bash
# List all subjects (schemas)
curl http://localhost:8081/subjects

# Get latest schema version
curl http://localhost:8081/subjects/employee-avro-topic-value/versions/latest

# Get all versions of a schema
curl http://localhost:8081/subjects/employee-avro-topic-value/versions

# Check schema compatibility
curl -X POST http://localhost:8081/compatibility/subjects/employee-avro-topic-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "{...}"}'
```

### 🔍 How to Check if Schema is Registered

There are multiple ways to verify your schema is registered in Schema Registry:

#### Method 1: Schema Registry REST API (Recommended)

```bash
# 1. List all registered schemas (subjects)
curl http://localhost:8081/subjects
# Output: ["employee-avro-topic-value"]  ← Schema is registered!
# Output: []                              ← No schemas registered yet

# 2. Get schema details
curl http://localhost:8081/subjects/employee-avro-topic-value/versions/latest
# Output: {"subject":"employee-avro-topic-value","version":1,"id":1,"schema":"{...}"}

# 3. Get schema by ID
curl http://localhost:8081/schemas/ids/1

# 4. Get all versions of a schema
curl http://localhost:8081/subjects/employee-avro-topic-value/versions
# Output: [1, 2, 3]  ← Three versions registered

# 5. Check if specific schema exists
curl -s -o /dev/null -w "%{http_code}" http://localhost:8081/subjects/employee-avro-topic-value/versions/latest
# Output: 200  ← Schema exists
# Output: 404  ← Schema not found
```

#### Method 2: Schema Registry UI Tools

| Tool | URL | Description |
|------|-----|-------------|
| **Schema Registry UI** | http://localhost:8081 | Basic REST API |
| **Confluent Control Center** | http://localhost:9021 | Full GUI (if added to docker-compose) |
| **AKHQ** | http://localhost:8080 | Open-source Kafka GUI |
| **Offset Explorer** | Desktop App | View schemas in GUI |

#### Method 3: Check via Application Logs

When producer sends first message, you'll see:
```
INFO  - Registering schema for subject employee-avro-topic-value
INFO  - Registered schema with id 1
```

#### Schema Subject Naming Convention

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    SCHEMA SUBJECT NAMING                                     │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   Topic Name: employee-avro-topic                                           │
│                                                                              │
│   Key Schema Subject:   employee-avro-topic-key                             │
│   Value Schema Subject: employee-avro-topic-value  ← Most common            │
│                                                                              │
│   Format: {topic-name}-{key|value}                                          │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

#### Useful Schema Registry API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/subjects` | GET | List all subjects |
| `/subjects/{subject}/versions` | GET | List all versions |
| `/subjects/{subject}/versions/latest` | GET | Get latest schema |
| `/subjects/{subject}/versions/{version}` | GET | Get specific version |
| `/schemas/ids/{id}` | GET | Get schema by ID |
| `/schemas/types` | GET | List supported schema types |
| `/config` | GET | Get global compatibility config |
| `/config/{subject}` | GET | Get subject compatibility config |

### Key Benefits of Avro + Schema Registry

| Benefit | Description |
|---------|-------------|
| **Schema Evolution** | Add/remove fields without breaking consumers |
| **Contract Enforcement** | Schema Registry validates all changes |
| **Compact Format** | Binary encoding is smaller than JSON |
| **Type Safety** | Generated Java classes with compile-time checks |
| **Documentation** | Schema serves as data documentation |
| **Versioning** | All schema versions are tracked |

### Avro vs JSON Comparison

| Aspect | JSON | Avro |
|--------|------|------|
| **Schema** | No schema, self-describing | Schema required, stored separately |
| **Size** | Larger (field names in every message) | Smaller (binary, no field names) |
| **Evolution** | Manual handling | Automatic with compatibility rules |
| **Type Safety** | Runtime only | Compile-time (generated classes) |
| **Speed** | Slower parsing | Faster binary encoding |
| **Use Case** | Simple, small data | Large scale, enterprise |

### Summary

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              AVRO SUMMARY                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  COMPONENTS:                                                                 │
│  ├── employee.avsc          → Schema definition                             │
│  ├── avro-maven-plugin      → Generates Employee.java                       │
│  ├── KafkaAvroSerializer    → Converts object to binary                     │
│  ├── KafkaAvroDeserializer  → Converts binary to object                     │
│  └── Schema Registry        → Stores & validates schemas                    │
│                                                                              │
│  BENEFITS:                                                                   │
│  ✅ Schema evolution without breaking changes                               │
│  ✅ No need to create new producer/consumer for schema changes              │
│  ✅ Compact binary format                                                   │
│  ✅ Type-safe generated classes                                             │
│  ✅ Central schema management                                               │
│                                                                              │
│  WHEN TO USE:                                                                │
│  • Enterprise systems with evolving data structures                         │
│  • High-throughput systems (binary is faster)                               │
│  • Multiple producers/consumers sharing same schema                         │
│  • Need strict data contracts                                               │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 🔌 API Endpoints

### JSON Producer (Port 9191)

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/producer-app/publish` | Publish string message |
| POST | `/producer-app/publish/customer` | Publish Customer (Kafka decides partition) |
| POST | `/producer-app/publish/customer/partition/{partition}` | Publish to specific partition |
| POST | `/producer-app/publish/customer/partition/{partition}/key/{key}` | Publish with key to partition |
| POST | `/producer-app/publish/orders` | Publish to orders topic |
| GET | `/producer-app/publish/bulk/{message}` | Bulk publish 1000 messages |

### Avro Producer (Port 9393)

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/avro-producer/employee` | Publish Employee with Avro serialization |
| POST | `/avro-producer/employee/partition/{partition}` | Publish to specific partition |
| POST | `/avro-producer/employee/minimal` | Publish with only required fields |

---

## 🧪 Testing

### 1. Start Kafka (KRaft Mode - No Zookeeper!)

**Option A: Using Docker Compose (Recommended)**
```bash
# Navigate to avro-producer project (has docker-compose.yml)
cd springboot-kafka-avro-producer

# Start Kafka + Schema Registry
docker-compose up -d

# Verify services are running
docker-compose ps
```

**Option B: Using Kafka CLI (KRaft Mode)**
```bash
# Generate Cluster ID
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"

# Format storage
bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/kraft/server.properties

# Start Kafka with KRaft
bin/kafka-server-start.sh config/kraft/server.properties
```

### 2. Start Applications

**JSON Producer/Consumer:**
```bash
# Producer (port 9191)
cd springboot-kafka-producer && mvn spring-boot:run

# Consumer (port 9292)
cd springboot-kafka-consumer && mvn spring-boot:run
```

**Avro Producer/Consumer:**
```bash
# First generate Avro classes
cd springboot-kafka-avro-producer && mvn generate-sources compile
cd springboot-kafka-avro-consumer && mvn generate-sources compile

# Avro Producer (port 9393)
cd springboot-kafka-avro-producer && mvn spring-boot:run

# Avro Consumer (port 9494)
cd springboot-kafka-avro-consumer && mvn spring-boot:run
```

### 3. Test JSON Endpoints

```bash
# Send Customer (Kafka decides partition)
curl -X POST http://localhost:9191/producer-app/publish/customer \
  -H "Content-Type: application/json" \
  -d '{"id": 1, "name": "John", "email": "john@test.com", "contactNo": "123"}'

# Send to specific partition 0
curl -X POST http://localhost:9191/producer-app/publish/customer/partition/0 \
  -H "Content-Type: application/json" \
  -d '{"id": 2, "name": "Jane", "email": "jane@test.com", "contactNo": "456"}'

# Test Retry & DLT (name contains FAIL)
curl -X POST http://localhost:9191/producer-app/publish/customer \
  -H "Content-Type: application/json" \
  -d '{"id": 3, "name": "FAIL_Customer", "email": "fail@test.com", "contactNo": "789"}'
```

### 4. Test Avro Endpoints

```bash
# Send Employee with Avro (all fields)
curl -X POST http://localhost:9393/avro-producer/employee \
  -H "Content-Type: application/json" \
  -d '{
    "id": 1,
    "name": "John Doe",
    "email": "john@company.com",
    "department": "Engineering",
    "salary": 75000.00,
    "phoneNumber": "+1-555-0123",
    "address": "123 Main St"
  }'

# Send minimal Employee (only required fields)
curl -X POST http://localhost:9393/avro-producer/employee/minimal \
  -H "Content-Type: application/json" \
  -d '{
    "id": 2,
    "name": "Jane Doe",
    "email": "jane@company.com",
    "department": "HR",
    "salary": 65000.00
  }'

# Send to specific partition
curl -X POST http://localhost:9393/avro-producer/employee/partition/0 \
  -H "Content-Type: application/json" \
  -d '{
    "id": 3,
    "name": "Bob Smith",
    "email": "bob@company.com",
    "department": "Finance",
    "salary": 80000.00
  }'
```

### 5. Verify Schema Registry

```bash
# List all registered schemas
curl http://localhost:8081/subjects

# Get latest schema for employee topic
curl http://localhost:8081/subjects/employee-avro-topic-value/versions/latest

# Get all versions
curl http://localhost:8081/subjects/employee-avro-topic-value/versions
```

### 6. Consumer Logs

**JSON Consumer:**
```
Received Customer - Partition: 0, Offset: 5, Customer: Customer{id=1, name='John'...}
```

**Avro Consumer:**
```
║ RECEIVED EMPLOYEE (AVRO DESERIALIZED)
║ Partition    : 0
║ ID           : 1
║ Name         : John Doe
║ Department   : Engineering
```

---

## ⚡ Quick Reference

### JSON Producer Config
```java
props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
```

### JSON Consumer Config
```java
props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
props.put(ConsumerConfig.GROUP_ID_CONFIG, "my-consumer-group");
props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
```

### Avro Producer Config
```java
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
props.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081");
props.put(KafkaAvroSerializerConfig.AUTO_REGISTER_SCHEMAS, true);
```

### Avro Consumer Config
```java
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
props.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081");
props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
```

### Retry & DLT
```java
@RetryableTopic(
    attempts = "4",
    backoff = @Backoff(delay = 1000, multiplier = 2.0),
    dltTopicSuffix = "-dlt",
    include = {RuntimeException.class}
)
@KafkaListener(topics = "my-topic", groupId = "my-group")
public void consume(ConsumerRecord<String, Customer> record) { }

@DltHandler
public void handleDlt(ConsumerRecord<String, Customer> record) { }
```

### Send to Partition
```java
kafkaTemplate.send(topic, partition, key, value);
```

### KafkaListener
```java
@KafkaListener(topics = "my-topic", groupId = "my-group", concurrency = "3")
public void consume(ConsumerRecord<String, Customer> record) { }
```

---

## 📊 Summary

| Component | File | Purpose |
|-----------|------|---------|
| Producer Config | `KafkaProducerConfig.java` | Serializer, acks, retries |
| Consumer Config | `KafkaConsumerConfig.java` | Deserializer, group-id, concurrency |
| Avro Producer Config | `KafkaAvroProducerConfig.java` | Avro serializer + Schema Registry |
| Avro Consumer Config | `KafkaAvroConsumerConfig.java` | Avro deserializer + Schema Registry |
| Topic Config | `KafkaTopicConfig.java` | Create topics at startup |
| Publisher | `KafkaMessagePublisher.java` | Send messages |
| Consumer | `KafkaMessageConsumer.java` | Receive messages + @DltHandler |
| Avro Schema | `employee.avsc` | Avro schema definition |
| Controller | `EventController.java` | REST endpoints |
| DTO | `Customer.java` / `Employee.java` | Data objects |

---

## 🔗 Related Files

### JSON Projects

| File | Project | Purpose |
|------|---------|---------|
| `KafkaProducerConfig.java` | Producer | JSON Serializer configuration |
| `KafkaConsumerConfig.java` | Consumer | JSON Deserializer + listener factory |
| `KafkaMessageConsumer.java` | Consumer | @KafkaListener + @RetryableTopic + @DltHandler |
| `application.yaml` | Both | Bootstrap servers, topics |

### Avro Projects

| File | Project | Purpose |
|------|---------|---------|
| `KafkaAvroProducerConfig.java` | Avro Producer | Avro Serializer + Schema Registry |
| `KafkaAvroConsumerConfig.java` | Avro Consumer | Avro Deserializer + Schema Registry |
| `employee.avsc` | Both | Avro schema definition |
| `docker-compose.yml` | Avro Producer | Kafka + Schema Registry (KRaft) |
