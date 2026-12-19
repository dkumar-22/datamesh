package io.datamesh.cdc;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A source-agnostic view of one Debezium change event.
 *
 * @param sourceId the DataMesh source id (equals the Debezium {@code topic.prefix})
 * @param table qualified table name, e.g. {@code public.customers} or {@code shop.orders}
 * @param key canonical string form of the primary key, e.g. {@code customer_id=42}
 * @param before row image before the change (null for create/snapshot; only complete if the source
 *     is configured to send it, e.g. {@code REPLICA IDENTITY FULL} on PostgreSQL)
 * @param after row image after the change (null for delete)
 * @param position where in the source's log this change happened
 * @param tsMs the time the connector processed the event (informational only; never used for ordering)
 * @param snapshot true if the row came from the initial snapshot rather than the live log
 */
public record ChangeEvent(
        String sourceId,
        String table,
        String key,
        Op op,
        Map<String, Object> before,
        Map<String, Object> after,
        Position position,
        long tsMs,
        boolean snapshot) {

    public ChangeEvent {
        Objects.requireNonNull(sourceId, "sourceId");
        Objects.requireNonNull(table, "table");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(op, "op");
        Objects.requireNonNull(position, "position");
        before = immutableCopy(before);
        after = immutableCopy(after);
    }

    /** Globally unique identity of the row this event is about. */
    public String rowId() {
        return sourceId + "/" + table + "/" + key;
    }

    // LinkedHashMap, not Map.copyOf: database columns can legitimately be NULL.
    private static Map<String, Object> immutableCopy(Map<String, Object> m) {
        return m == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(m));
    }
}
