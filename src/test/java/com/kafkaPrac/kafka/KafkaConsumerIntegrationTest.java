package com.kafkaPrac.kafka;

import com.kafkaPrac.kafka.consumer.KafkaMessageConsumer;
import com.kafkaPrac.kafka.dto.Customer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.HashMap;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Integration tests for Kafka Consumer using Testcontainers
 * Tests: Normal consumption, Retry mechanism, DLT handling
 */
@SpringBootTest
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaConsumerIntegrationTest {

    @Container
    static KafkaContainer kafkaContainer = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.5.0")
    );

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafkaContainer::getBootstrapServers);
        registry.add("app.kafka.topics.default", () -> "my-topic");
        registry.add("app.kafka.topics.orders", () -> "order-topic");
        registry.add("app.kafka.consumer.group-id", () -> "test-consumer-group");
    }

    @SpyBean
    private KafkaMessageConsumer kafkaMessageConsumer;

    private Producer<String, Customer> producer;

    @BeforeAll
    void setUp() {
        Map<String, Object> producerProps = new HashMap<>();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        DefaultKafkaProducerFactory<String, Customer> producerFactory =
                new DefaultKafkaProducerFactory<>(producerProps);
        producer = producerFactory.createProducer();
    }

    @AfterAll
    void tearDown() {
        if (producer != null) {
            producer.close();
        }
    }

    @Test
    void testConsumeCustomer_Success() throws InterruptedException {
        Customer customer = createTestCustomer(1, "John Doe", "john@example.com", "1234567890");
        producer.send(new ProducerRecord<>("my-topic", customer));
        producer.flush();

        Thread.sleep(3000);
        verify(kafkaMessageConsumer, atLeastOnce()).consumeCustomer(any());
    }

    @Test
    void testRetryAndDLT_WhenProcessingFails() throws InterruptedException {
        // Customer with "FAIL" in name triggers retry and eventually DLT
        Customer failingCustomer = createTestCustomer(100, "FAIL_Customer", "fail@example.com", "0000000000");
        producer.send(new ProducerRecord<>("my-topic", failingCustomer));
        producer.flush();

        // Wait for retries (4 attempts with backoff) + DLT processing
        Thread.sleep(15000);

        // Verify consumer attempted processing (multiple times due to retries)
        verify(kafkaMessageConsumer, atLeast(1)).consumeCustomer(any());

        // Verify DLT handler was called after retries exhausted
        verify(kafkaMessageConsumer, atLeastOnce()).handleDlt(any(), any(), any());
    }

    @Test
    void testNormalMessage_NoRetry_NoDLT() throws InterruptedException {
        Customer normalCustomer = createTestCustomer(102, "Normal Customer", "normal@example.com", "2222222222");
        reset(kafkaMessageConsumer);

        producer.send(new ProducerRecord<>("my-topic", normalCustomer));
        producer.flush();

        Thread.sleep(3000);

        verify(kafkaMessageConsumer, atLeastOnce()).consumeCustomer(any());
        verify(kafkaMessageConsumer, never()).handleDlt(any(), any(), any());
    }

    private Customer createTestCustomer(int id, String name, String email, String contactNo) {
        Customer customer = new Customer();
        customer.setId(id);
        customer.setName(name);
        customer.setEmail(email);
        customer.setContactNo(contactNo);
        return customer;
    }
}
