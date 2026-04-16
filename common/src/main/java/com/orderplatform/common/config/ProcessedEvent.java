package com.orderplatform.common.config;

import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import java.time.Instant;

/**
 * Tracks processed event IDs for idempotent consumption.
 * Each service maintains its own processed_events table.
 */
@Table("processed_events")
public record ProcessedEvent(
    @Id String eventId,
    String consumerId,
    Instant processedAt
) {
    public static ProcessedEvent of(String eventId, String consumerId) {
        return new ProcessedEvent(eventId, consumerId, Instant.now());
    }
}
