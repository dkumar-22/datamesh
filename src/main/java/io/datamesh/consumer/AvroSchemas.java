package io.datamesh.consumer;

import io.datamesh.catalog.ColumnDef;
import io.datamesh.catalog.TypeMapping;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;

/**
 * Derives a dataset's columns from the Avro schema of a Debezium envelope.
 *
 * <p>The columns are the fields of the envelope's {@code after} record. The envelope <b>schema</b>
 * carries them even for a delete (whose {@code after} <b>value</b> is null), so the first event seen
 * for a table can be a delete and the dataset is still created correctly.
 *
 * <p>Type mapping is delegated to {@link TypeMapping}, which is unit-tested. This class only walks the
 * Avro structure: unwrap the nullable union, read the physical type and the {@code connect.name}
 * logical-type property Debezium attaches.
 */
final class AvroSchemas {

    // Schema objects are cached per schema id by the registry serde, so identity is a cheap, correct key.
    private static final Map<Schema, List<ColumnDef>> CACHE = Collections.synchronizedMap(new IdentityHashMap<>());

    private AvroSchemas() {}

    static List<ColumnDef> afterColumns(Schema envelope) {
        return CACHE.computeIfAbsent(envelope, AvroSchemas::derive);
    }

    private static List<ColumnDef> derive(Schema envelope) {
        Schema.Field after = envelope.getField("after");
        if (after == null) {
            throw new IllegalArgumentException("Envelope schema has no 'after' field: " + envelope.getFullName());
        }
        Schema record = nonNull(after.schema());
        if (record.getType() != Schema.Type.RECORD) {
            throw new IllegalArgumentException("'after' is not a record in " + envelope.getFullName());
        }
        List<ColumnDef> columns = new ArrayList<>();
        for (Schema.Field f : record.getFields()) {
            Schema fieldSchema = f.schema();
            boolean nullable = fieldSchema.getType() == Schema.Type.UNION
                    && fieldSchema.getTypes().stream().anyMatch(t -> t.getType() == Schema.Type.NULL);
            Schema value = nonNull(fieldSchema);
            columns.add(new ColumnDef(f.name(),
                    TypeMapping.map(value.getType().getName(), value.getProp("connect.name")), nullable));
        }
        return List.copyOf(columns);
    }

    private static Schema nonNull(Schema s) {
        if (s.getType() != Schema.Type.UNION) {
            return s;
        }
        return s.getTypes().stream()
                .filter(t -> t.getType() != Schema.Type.NULL)
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Union has no non-null branch"));
    }
}
