package com.kafkaPrac.kafka.consumer;

import com.kafkaPrac.kafka.dto.Customer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

/**
 * Kafka Message Consumer with Retry and DLT Support
 *
 * Uses @RetryableTopic annotation for automatic retry and Dead Letter Topic handling.
 *
 * FLOW:
 * 1. Message arrives → Consumer processes
 * 2. If exception thrown → Retry with exponential backoff (configured attempts)
 * 3. If all retries fail → Message sent to DLT (Dead Letter Topic)
 * 4. @DltHandler processes failed messages from DLT
 */
@Service
public class KafkaMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(KafkaMessageConsumer.class);

    /**
     * Consumer for Customer objects with RETRY and DLT support.
     *
     * @RetryableTopic configuration:
     * - attempts = 4: Total 4 attempts (1 initial + 3 retries)
     * - backoff: Exponential backoff starting at 1s, multiplier 2x, max 10s
     * - DLT: Automatically created as {topic}-dlt
     *
     * RETRY TIMING:
     * - Attempt 1: Immediate (initial try)
     * - Attempt 2: After 1 second
     * - Attempt 3: After 2 seconds
     * - Attempt 4: After 4 seconds
     * - After 4 failures: → my-topic-dlt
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
        log.info("Received Customer - Partition: {}, Offset: {}, Customer: {}, Thread: {}",
                record.partition(),
                record.offset(),
                customer,
                Thread.currentThread().getName());

        processCustomer(customer);
    }

    /**
     * Dead Letter Topic Handler - Processes messages that failed all retry attempts.
     *
     * This method is automatically called for messages sent to DLT.
     * Use for: logging, alerting, storing for manual review, etc.
     */
    @DltHandler
    public void handleDlt(ConsumerRecord<String, Customer> record,
                          @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                          @Header(KafkaHeaders.EXCEPTION_MESSAGE) String exceptionMessage) {
        log.error("╔══════════════════════════════════════════════════════════════╗");
        log.error("║              DLT HANDLER - FAILED MESSAGE                    ║");
        log.error("╠══════════════════════════════════════════════════════════════╣");
        log.error("║ Topic     : {}", topic);
        log.error("║ Partition : {}", record.partition());
        log.error("║ Offset    : {}", record.offset());
        log.error("║ Key       : {}", record.key());
        log.error("║ Value     : {}", record.value());
        log.error("║ Exception : {}", exceptionMessage);
        log.error("╚══════════════════════════════════════════════════════════════╝");

        // TODO: Add your recovery logic here
        // - Save to database for manual review
        // - Send alert to monitoring system
        // - Forward to another system
    }

    /**
     * Consumer for SPECIFIC PARTITION 0 only
     */
    @KafkaListener(
            topicPartitions = @TopicPartition(
                    topic = "my-topic",
                    partitions = {"0"}
            ),
            groupId = "partition-0-group"
    )
    public void consumeFromPartition0(ConsumerRecord<String, Customer> record) {
        log.info("[PARTITION-0 CONSUMER] Partition: {}, Offset: {}, Customer: {}",
                record.partition(),
                record.offset(),
                record.value());
    }

    /**
     * Consumer for SPECIFIC PARTITIONS 1 and 2
     */
    @KafkaListener(
            topicPartitions = @TopicPartition(
                    topic = "my-topic",
                    partitions = {"1", "2"}
            ),
            groupId = "partition-1-2-group"
    )
    public void consumeFromPartitions1And2(ConsumerRecord<String, Customer> record) {
        log.info("[PARTITION-1-2 CONSUMER] Partition: {}, Offset: {}, Customer: {}",
                record.partition(),
                record.offset(),
                record.value());
    }

    /**
     * Consumer for orders topic
     */
    @KafkaListener(
            topics = "${app.kafka.topics.orders}",
            groupId = "${app.kafka.consumer.group-id}",
            concurrency = "3"
    )
    public void consumeFromOrdersTopic(ConsumerRecord<String, Customer> record) {
        log.info("Received from 'orders-topic' - Partition: {}, Offset: {}, Key: {}, Value: {}, Thread: {}",
                record.partition(),
                record.offset(),
                record.key(),
                record.value(),
                Thread.currentThread().getName());
    }

    /**
     * Process Customer - throws exception if name contains "FAIL" to demo retry
     */
    private void processCustomer(Customer customer) {
        if (customer != null && customer.getName() != null
                && customer.getName().toUpperCase().contains("FAIL")) {
            log.error("Processing FAILED for customer: {} - Triggering retry...", customer.getName());
            throw new RuntimeException("Simulated failure for: " + customer.getName());
        }

        log.debug("Processing customer: id={}, name={}, email={}",
                customer != null ? customer.getId() : null,
                customer != null ? customer.getName() : null,
                customer != null ? customer.getEmail() : null);
    }
}
