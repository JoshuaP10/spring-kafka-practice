package com.example.itemstore.producer;

import com.example.itemstore.config.AppTopicProperties;
import com.example.itemstore.model.ItemStoreEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes events to the main topic, keyed by item:store so that all events for
 * the same item-store land on the same partition (preserving per-key ordering).
 */
@Component
public class ItemStoreEventProducer {

    private static final Logger log = LoggerFactory.getLogger(ItemStoreEventProducer.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AppTopicProperties topics;

    public ItemStoreEventProducer(KafkaTemplate<String, Object> kafkaTemplate,
                                  AppTopicProperties topics) {
        this.kafkaTemplate = kafkaTemplate;
        this.topics = topics;
    }

    public CompletableFuture<Void> publish(ItemStoreEvent event) {
        return kafkaTemplate.send(topics.main(), event.key(), event)
                .thenAccept(result -> {
                    var md = result.getRecordMetadata();
                    log.info("Published {} to {}-{}@{}", event.key(), md.topic(), md.partition(), md.offset());
                })
                .exceptionally(ex -> {
                    log.error("Failed to publish {}: {}", event.key(), ex.getMessage());
                    throw new IllegalStateException("publish failed", ex);
                });
    }
}
