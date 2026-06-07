package com.example.itemstore;

import com.example.itemstore.model.EventType;
import com.example.itemstore.model.ItemStoreEvent;
import com.example.itemstore.producer.ItemStoreEventProducer;
import com.example.itemstore.service.EventProcessor;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end test against an in-process (embedded) Kafka broker:
 *   1. A valid event is consumed and processed.
 *   2. An invalid event fails validation and is routed to the .DLT topic.
 *
 * No Docker required — spring-kafka-test spins up a KRaft broker in the JVM.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.consumer.auto-offset-reset=earliest"
})
@EmbeddedKafka(partitions = 1, topics = {"item-store-events", "item-store-events.DLT"})
class ItemStoreEventFlowTest {

    @Autowired
    private ItemStoreEventProducer producer;

    @Autowired
    private EventProcessor processor;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Test
    void validEventIsProcessed() {
        long before = processor.processedCount();

        producer.publish(new ItemStoreEvent(
                1001L, 42, "V-REPLEN", EventType.ADD, Instant.now(), "modular"));

        await().atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(processor.processedCount()).isGreaterThan(before));
    }

    @Test
    void invalidEventGoesToDeadLetterTopic() {
        // validityType "X-9" violates the ^[AV]-.+$ constraint -> non-retryable -> DLT.
        producer.publish(new ItemStoreEvent(
                2002L, 7, "X-9", EventType.ADD, Instant.now(), "item-driven"));

        try (Consumer<String, String> dltConsumer = newConsumer()) {
            embeddedKafka.consumeFromAnEmbeddedTopic(dltConsumer, "item-store-events.DLT");
            ConsumerRecords<String, String> records =
                    KafkaTestUtils.getRecords(dltConsumer, Duration.ofSeconds(10));

            assertThat(records.count()).isGreaterThan(0);
            assertThat(records.iterator().next().value()).contains("X-9");
        }
    }

    private Consumer<String, String> newConsumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new KafkaConsumer<>(props);
    }
}
