package io.datamesh.catalog;

import java.util.List;

/**
 * Outcome of comparing an incoming schema with the registered one.
 *
 * @param resulting the columns the dataset should have after this decision. For {@link Kind#BREAKING}
 *     this is the unchanged current schema: breaking changes are never applied automatically.
 */
public record SchemaDecision(Kind kind, List<ColumnDef> resulting, List<String> notes) {

    public enum Kind {
        /** First time this dataset is seen. */
        NEW,
        NO_CHANGE,
        /** Only new (nullable) columns appeared. Applied automatically. */
        ADDITIVE,
        /** Existing columns were widened (e.g. INTEGER to BIGINT). Applied automatically. */
        WIDENING,
        /** A column was removed or changed incompatibly. Held for an operator decision. */
        BREAKING
    }

    public SchemaDecision {
        resulting = List.copyOf(resulting);
        notes = List.copyOf(notes);
    }

    public boolean needsNewVersion() {
        return kind == Kind.NEW || kind == Kind.ADDITIVE || kind == Kind.WIDENING;
    }
}
