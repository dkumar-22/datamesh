package io.datamesh.sink;

import io.datamesh.catalog.ColumnDef;
import io.datamesh.catalog.Identifiers;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Generates every SQL statement that depends on a dataset name or schema.
 *
 * <p>Kept free of JDBC so the exact text can be executed against a real PostgreSQL in tests. All
 * identifiers pass through {@link Identifiers}; values are always bound parameters.
 */
public final class DatasetSql {

    private DatasetSql() {}

    public static String rawTable(String datasetId) {
        return "dm_raw." + Identifiers.quote(Identifiers.requireDatasetId(datasetId));
    }

    public static String view(String datasetId) {
        return "dm." + Identifiers.quote(Identifiers.requireDatasetId(datasetId));
    }

    /**
     * Latest state per row. {@code deleted} rows stay as tombstones carrying the delete's position,
     * so an older duplicate can never resurrect them.
     */
    public static String createRawTable(String datasetId) {
        return "CREATE TABLE IF NOT EXISTS " + rawTable(datasetId) + " ("
                + "row_key text PRIMARY KEY, "
                + "data jsonb, "
                + "deleted boolean NOT NULL DEFAULT false, "
                + "pos_major bigint NOT NULL, pos_minor bigint NOT NULL, pos_tiebreak bigint NOT NULL, "
                + "updated_at timestamptz NOT NULL DEFAULT now(), "
                + "CHECK (deleted = (data IS NULL)))";
    }

    /**
     * Conditional write. Parameters: 1 row_key, 2 data (jsonb text, nullable), 3 deleted, 4-6 position.
     * Returns a row only if the write was applied, so "no row" means DUPLICATE or STALE.
     */
    public static String upsert(String datasetId) {
        String t = rawTable(datasetId);
        return "INSERT INTO " + t + " AS t (row_key, data, deleted, pos_major, pos_minor, pos_tiebreak) "
                + "VALUES (?, ?::jsonb, ?, ?, ?, ?) "
                + "ON CONFLICT (row_key) DO UPDATE SET "
                + "data = EXCLUDED.data, deleted = EXCLUDED.deleted, "
                + "pos_major = EXCLUDED.pos_major, pos_minor = EXCLUDED.pos_minor, "
                + "pos_tiebreak = EXCLUDED.pos_tiebreak, updated_at = now() "
                + "WHERE (EXCLUDED.pos_major, EXCLUDED.pos_minor, EXCLUDED.pos_tiebreak) "
                + "    > (t.pos_major, t.pos_minor, t.pos_tiebreak) "
                + "RETURNING 1";
    }

    /** Parameter 1 row_key. Used only to classify a rejected write as DUPLICATE or STALE. */
    public static String selectPosition(String datasetId) {
        return "SELECT data::text, deleted, pos_major, pos_minor, pos_tiebreak FROM "
                + rawTable(datasetId) + " WHERE row_key = ?";
    }

    /**
     * Run before {@link #createView} in the same transaction. CREATE OR REPLACE VIEW cannot change a
     * column's type (widening INTEGER to BIGINT fails), so the view is dropped and recreated instead.
     * PostgreSQL DDL is transactional: readers block briefly, then see the new view, never a missing one.
     */
    public static String dropView(String datasetId) {
        return "DROP VIEW IF EXISTS " + view(datasetId);
    }

    /** Typed view over live rows. Recreated whenever the schema version changes. */
    public static String createView(String datasetId, List<ColumnDef> columns) {
        String select = columns.stream()
                .map(c -> c.type().extract(c.name()) + " AS " + Identifiers.quote(c.name()))
                .collect(Collectors.joining(", "));
        return "CREATE VIEW " + view(datasetId) + " AS SELECT " + select
                + " FROM " + rawTable(datasetId) + " WHERE NOT deleted";
    }
}
