package io.datamesh.cdc;

import java.util.Map;
import java.util.Optional;
import java.util.StringJoiner;
import java.util.TreeMap;

/**
 * Turns a decoded Debezium envelope (key + value as plain maps) into a {@link ChangeEvent}.
 *
 * <p>The envelope looks like:
 *
 * <pre>
 * { "op": "u", "before": {...}, "after": {...},
 *   "source": { "connector": "postgresql", "schema": "public", "table": "customers", "lsn": 123, "snapshot": "false" },
 *   "ts_ms": 1700000000000 }
 * </pre>
 *
 * <p>Pure Java on purpose: no Kafka, Avro or Spring types, so it is trivially unit-testable.
 */
public final class EnvelopeMapper {

    /**
     * @return empty for records that are not data changes: tombstones (null value, emitted after a
     *     delete so Kafka log compaction can drop the key), heartbeats, and schema-change records.
     * @throws IllegalArgumentException for malformed or unsupported events (these go to the DLQ)
     */
    public Optional<ChangeEvent> map(String sourceId, Map<String, Object> key, Map<String, Object> value) {
        if (value == null) {
            return Optional.empty(); // tombstone
        }
        Object opCode = value.get("op");
        if (opCode == null) {
            return Optional.empty(); // heartbeat / schema change / transaction marker
        }
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException(
                    "Change event has no key. Tables without a primary key cannot be ordered per row; "
                            + "give the table a PK or configure message.key.columns.");
        }

        Op op = Op.fromCode(String.valueOf(opCode));
        Map<String, Object> source = asMap(value.get("source"), "source");
        String connector = String.valueOf(source.get("connector"));

        String table;
        Position position;
        switch (connector) {
            case "postgresql" -> {
                table = text(source, "schema") + "." + text(source, "table");
                position = Position.postgres(requiredLong(source, "lsn"));
            }
            case "mysql" -> {
                table = text(source, "db") + "." + text(source, "table");
                position = Position.mysql(text(source, "file"), requiredLong(source, "pos"), optionalLong(source, "row"));
            }
            default -> throw new IllegalArgumentException("Unsupported connector type: " + connector);
        }

        Object snapshotFlag = source.get("snapshot");
        boolean snapshot = op == Op.SNAPSHOT_READ
                || (snapshotFlag != null && !"false".equals(String.valueOf(snapshotFlag)));

        long tsMs = value.get("ts_ms") instanceof Number n ? n.longValue() : 0L;

        return Optional.of(new ChangeEvent(
                sourceId,
                table,
                canonicalKey(key),
                op,
                optionalMap(value.get("before")),
                optionalMap(value.get("after")),
                position,
                tsMs,
                snapshot));
    }

    /** Stable string form of a (possibly composite) key: fields sorted by name, "a=1,b=2". */
    static String canonicalKey(Map<String, Object> key) {
        StringJoiner joiner = new StringJoiner(",");
        new TreeMap<>(key).forEach((k, v) -> joiner.add(k + "=" + v));
        return joiner.toString();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o, String field) {
        if (o instanceof Map<?, ?> m) {
            return (Map<String, Object>) m;
        }
        throw new IllegalArgumentException("Expected '" + field + "' to be an object but was " + o);
    }

    private static Map<String, Object> optionalMap(Object o) {
        return o == null ? null : asMap(o, "row image");
    }

    private static String text(Map<String, Object> m, String field) {
        Object v = m.get(field);
        if (v == null) {
            throw new IllegalArgumentException("Missing source." + field);
        }
        return String.valueOf(v);
    }

    private static long requiredLong(Map<String, Object> m, String field) {
        Object v = m.get(field);
        if (v == null) {
            throw new IllegalArgumentException("Missing source." + field);
        }
        return toLong(v, field);
    }

    private static long optionalLong(Map<String, Object> m, String field) {
        Object v = m.get(field);
        return v == null ? 0L : toLong(v, field);
    }

    private static long toLong(Object v, String field) {
        if (v instanceof Number n) {
            return n.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(v));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("source." + field + " is not a number: " + v, e);
        }
    }
}
