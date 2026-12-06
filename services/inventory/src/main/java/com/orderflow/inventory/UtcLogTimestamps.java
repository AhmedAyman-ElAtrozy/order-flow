package com.orderflow.inventory;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

import org.springframework.boot.json.JsonWriter;
import org.springframework.boot.logging.structured.StructuredLoggingJsonMembersCustomizer;

/**
 * Writes the log line's {@code timestamp} in UTC with millisecond precision
 * ({@code 2026-12-06T19:38:33.842Z}), the same shape the other three services write.
 *
 * <p>Spring Boot's logstash layout formats {@code @timestamp} in the JVM's default zone with an
 * offset ({@code 21:38:33.8427759+02:00}). Merged with the UTC lines of the gateway, Orchestrator
 * and adapter, those lines sort after everything else as text, so trace-order.ps1 showed
 * Inventory's steps out of time order (Task 27 finding). Changing the JVM default zone instead
 * would also change how the application reads and writes local times, so only the log field is
 * rewritten. Registered with {@code logging.structured.json.customizer}.
 */
public class UtcLogTimestamps implements StructuredLoggingJsonMembersCustomizer<Object> {

    static final DateTimeFormatter UTC_MILLIS =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    @Override
    public void customize(JsonWriter.Members<Object> members) {
        // the processor sees the member before or after the rename, depending on the order
        // Spring applies them, so accept both names
        members.applyingValueProcessor(JsonWriter.ValueProcessor.of(String.class, UtcLogTimestamps::toUtc)
                .whenHasPath(p -> "@timestamp".equals(p.name()) || "timestamp".equals(p.name())));
    }

    static String toUtc(String value) {
        if (value == null) {
            return null;
        }
        try {
            return UTC_MILLIS.format(OffsetDateTime.parse(value).toInstant());
        } catch (DateTimeParseException e) {
            return value; // never lose a log line over its timestamp
        }
    }
}
