package io.datamesh.catalog;

import java.util.List;

/** An immutable, versioned schema of a dataset. Versions start at 1 and increase by 1. */
public record SchemaVersion(int version, List<ColumnDef> columns) {

    public SchemaVersion {
        if (version < 1) {
            throw new IllegalArgumentException("version must be >= 1");
        }
        if (columns == null || columns.isEmpty()) {
            throw new IllegalArgumentException("a schema needs at least one column");
        }
        columns = List.copyOf(columns);
    }
}
