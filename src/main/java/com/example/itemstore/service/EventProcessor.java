package com.example.itemstore.service;

import com.example.itemstore.model.ItemStoreEvent;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Business logic for a consumed event, with Micrometer instrumentation:
 *
 *  - itemstore.events           counter, tagged event_type / validity_class / store / source
 *  - itemstore.validity.flips   counter, incremented when an item-store flips A<->V
 *  - itemstore.processing.latency  timer (histogram) from event time to processing
 *
 * Note on cardinality: `store` is a bounded tag and fine to label; we deliberately
 * do NOT tag by itemId (unbounded) — that would explode the metric series count.
 */
@Service
public class EventProcessor {

    private static final Logger log = LoggerFactory.getLogger(EventProcessor.class);

    private final MeterRegistry registry;
    private final Timer processingLatency;

    // Artificial per-message processing delay, used to build consumer lag on
    // demand for the KEDA autoscaling demo. 0 = process as fast as possible.
    private final long delayMs;

    // Remembers the last validity class ("A"/"V") per item-store to detect flips.
    private final ConcurrentHashMap<String, String> lastValidityClass = new ConcurrentHashMap<>();

    private final AtomicLong processed = new AtomicLong();
    private final AtomicLong deletes = new AtomicLong();

    public EventProcessor(MeterRegistry registry,
                          @Value("${app.processing.delay-ms:0}") long delayMs) {
        this.registry = registry;
        this.delayMs = delayMs;
        this.processingLatency = Timer.builder("itemstore.processing.latency")
                .description("Time from event occurrence to processing")
                .publishPercentileHistogram()   // enables histogram buckets + exemplars
                .register(registry);
    }

    public void process(ItemStoreEvent event) {
        // Permanent, non-retryable failure path -> DLT.
        if (event.validityType() == null
                || !(event.validityType().startsWith("A-") || event.validityType().startsWith("V-"))) {
            throw new IllegalArgumentException("Unknown validityType: " + event.validityType());
        }

        final String store = String.valueOf(event.storeNbr());
        final String validityClass = event.validityClass();

        // Per-event counter with low-cardinality tags.
        registry.counter("itemstore.events",
                "event_type", event.eventType().name(),
                "validity_class", validityClass,
                "store", store,
                "source", event.sourceOrDefault()).increment();

        // Flip detection: did this item-store switch A<->V since we last saw it?
        String previous = lastValidityClass.put(event.key(), validityClass);
        if (previous != null && !previous.equals(validityClass)) {
            registry.counter("itemstore.validity.flips", "store", store).increment();
            log.info("VALIDITY FLIP item={} store={} {}->{}",
                    event.itemId(), event.storeNbr(), previous, validityClass);
        }

        // Optional artificial slowdown to create lag for the autoscaling demo.
        if (delayMs > 0) {
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // Processing latency (only if the event carried a timestamp).
        if (event.occurredAt() != null) {
            Duration latency = Duration.between(event.occurredAt(), Instant.now());
            if (!latency.isNegative()) {
                processingLatency.record(latency);
            }
        }

        switch (event.eventType()) {
            case ADD -> log.info("ADD item={} store={} validity={}",
                    event.itemId(), event.storeNbr(), event.validityType());
            case DELETE -> {
                deletes.incrementAndGet();
                log.info("DELETE item={} store={} validity={}",
                        event.itemId(), event.storeNbr(), event.validityType());
            }
        }
        processed.incrementAndGet();
    }

    public long processedCount() {
        return processed.get();
    }

    public long deleteCount() {
        return deletes.get();
    }
}
