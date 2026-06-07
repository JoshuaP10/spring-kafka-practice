package com.example.itemstore.model;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

import java.time.Instant;

/**
 * An add/delete event for a single item at a single store.
 *
 * Keyed by (itemId, storeNbr). `validityType` describes why the record exists:
 *   V-*  the item is replenished in the store
 *   A-*  some activity (return, sellable-not-replenished inventory, etc.)
 *
 * `source` is the upstream that produced the event (e.g. "modular",
 * "item-driven"); optional, defaults to "unknown" for metrics.
 *
 * A Java record = immutable, concise, and serializes cleanly to/from JSON.
 */
public record ItemStoreEvent(

        @NotNull(message = "itemId is required")
        @Positive(message = "itemId must be positive")
        Long itemId,

        @NotNull(message = "storeNbr is required")
        @Positive(message = "storeNbr must be positive")
        Integer storeNbr,

        @NotNull(message = "validityType is required")
        @Pattern(
                regexp = "^[AV]-.+$",
                message = "validityType must start with 'A-' or 'V-'")
        String validityType,

        @NotNull(message = "eventType is required")
        EventType eventType,

        Instant occurredAt,

        String source
) {
    /** Convenience accessor for the Kafka message key. */
    public String key() {
        return itemId + ":" + storeNbr;
    }

    /** Low-cardinality validity bucket ("A" or "V") for metric tags. */
    public String validityClass() {
        return (validityType != null && validityType.startsWith("V-")) ? "V" : "A";
    }

    /** Upstream source, defaulted for metrics. */
    public String sourceOrDefault() {
        return (source == null || source.isBlank()) ? "unknown" : source;
    }
}
