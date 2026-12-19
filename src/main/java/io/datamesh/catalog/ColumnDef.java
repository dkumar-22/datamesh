package io.datamesh.catalog;

import java.util.Objects;

/** One column of a dataset's schema. */
public record ColumnDef(String name, SqlType type, boolean nullable) {

    public ColumnDef {
        Identifiers.requireColumn(name);
        Objects.requireNonNull(type, "type");
    }
}
