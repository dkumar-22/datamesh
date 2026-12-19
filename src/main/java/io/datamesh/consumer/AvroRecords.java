package io.datamesh.consumer;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericEnumSymbol;
import org.apache.avro.generic.GenericRecord;

/**
 * Converts Avro {@link GenericRecord}s into plain Java maps so the CDC core
 * ({@code io.datamesh.cdc}) stays free of Avro types.
 *
 * <p>Known limitation (Milestone 1): Avro logical types are not applied, so a Debezium
 * {@code DECIMAL} arrives as a {@code ByteBuffer}, not a {@code BigDecimal}. Milestone 2 decodes
 * logical types when it maps rows to typed columns.
 */
final class AvroRecords {

    private AvroRecords() {}

    static Map<String, Object> toMap(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof GenericRecord record) {
            return recordToMap(record);
        }
        throw new IllegalArgumentException("Expected an Avro record but got " + value.getClass().getName());
    }

    private static Map<String, Object> recordToMap(GenericRecord record) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (Schema.Field field : record.getSchema().getFields()) {
            out.put(field.name(), convert(record.get(field.pos())));
        }
        return out;
    }

    private static Object convert(Object v) {
        if (v == null) {
            return null;
        }
        if (v instanceof GenericRecord r) {
            return recordToMap(r);
        }
        if (v instanceof CharSequence cs) {
            return cs.toString(); // Avro Utf8 -> String
        }
        if (v instanceof GenericEnumSymbol<?> e) {
            return e.toString();
        }
        if (v instanceof Collection<?> c) {
            return c.stream().map(AvroRecords::convert).toList();
        }
        if (v instanceof Map<?, ?> m) {
            Map<String, Object> out = new LinkedHashMap<>();
            m.forEach((k, val) -> out.put(String.valueOf(k), convert(val)));
            return out;
        }
        return v;
    }
}
