package com.example.itemstore.web;

import com.example.itemstore.model.ItemStoreEvent;
import com.example.itemstore.producer.ItemStoreEventProducer;
import com.example.itemstore.service.EventProcessor;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Map;

/** Tiny REST surface to publish events and observe processing counts. */
@RestController
@RequestMapping("/api/events")
public class EventController {

    private final ItemStoreEventProducer producer;
    private final EventProcessor processor;

    public EventController(ItemStoreEventProducer producer, EventProcessor processor) {
        this.producer = producer;
        this.processor = processor;
    }

    /** Publish an event to Kafka. Returns 202 once it's been accepted for sending. */
    @PostMapping
    public ResponseEntity<Map<String, Object>> publish(@Valid @RequestBody ItemStoreEvent event) {
        Instant ts = event.occurredAt() == null ? Instant.now() : event.occurredAt();
        ItemStoreEvent enriched = new ItemStoreEvent(
                event.itemId(), event.storeNbr(), event.validityType(),
                event.eventType(), ts, event.source());
        producer.publish(enriched);
        return ResponseEntity.accepted().body(Map.of("status", "accepted", "key", enriched.key()));
    }

    /** Simple stats so you can see the consumer doing work. */
    @GetMapping("/stats")
    public Map<String, Long> stats() {
        return Map.of(
                "processed", processor.processedCount(),
                "deletes", processor.deleteCount());
    }
}
