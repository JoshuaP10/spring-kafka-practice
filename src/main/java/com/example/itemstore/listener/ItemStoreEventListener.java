package com.example.itemstore.listener;

import com.example.itemstore.model.ItemStoreEvent;
import com.example.itemstore.service.EventProcessor;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Consumes item-store events. The {@code @Valid} payload is validated before the
 * method body runs; any failure (validation, bad JSON, or a thrown exception) is
 * handled by the configured DefaultErrorHandler (retry then DLT).
 */
@Component
public class ItemStoreEventListener {

    private static final Logger log = LoggerFactory.getLogger(ItemStoreEventListener.class);

    private final EventProcessor processor;

    public ItemStoreEventListener(EventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(topics = "${app.topic.main}", groupId = "${spring.kafka.consumer.group-id}")
    public void onEvent(
            @Valid @Payload ItemStoreEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.debug("Received event {} (partition={}, offset={})", event.key(), partition, offset);
        processor.process(event);
    }
}
