package io.datamesh.catalog;

import java.util.List;
import java.util.stream.Collectors;

/**
 * Every SQL statement the catalog runs, as constants, kept free of JDBC so each can be executed
 * verbatim against a real PostgreSQL in tests. Parameters are positional {@code ?}.
 */
public final class CatalogSql {

    private CatalogSql() {}

    /** Serialises schema changes per dataset across application instances. Parameter 1: dataset id. */
    public static final String LOCK_DATASET = "SELECT pg_advisory_xact_lock(hashtext(?))";

    public static final String INSERT_DATASET =
            "INSERT INTO dm_meta.dataset (dataset_id, source_id, source_table) VALUES (?, ?, ?) "
                    + "ON CONFLICT (dataset_id) DO NOTHING";

    /**
     * Parameters: dataset id, version, columns (jsonb text). Zero rows inserted means that version already
     * exists: another instance registered it first.
     */
    public static final String INSERT_SCHEMA_VERSION =
            "INSERT INTO dm_meta.schema_version (dataset_id, version, columns) VALUES (?, ?, ?::jsonb) "
                    + "ON CONFLICT (dataset_id, version) DO NOTHING";

    /** Parameters: dataset id, dataset id. Returns version, name, type, nullable, one row per column in order. */
    public static final String LATEST_SCHEMA =
            "SELECT sv.version, e.c->>'name', e.c->>'type', (e.c->>'nullable')::boolean "
                    + "FROM dm_meta.schema_version sv "
                    + "CROSS JOIN LATERAL jsonb_array_elements(sv.columns) WITH ORDINALITY AS e(c, ord) "
                    + "WHERE sv.dataset_id = ? "
                    + "AND sv.version = (SELECT max(version) FROM dm_meta.schema_version WHERE dataset_id = ?) "
                    + "ORDER BY e.ord";

    /** Parameters: dataset id, version, columns, reason. A newer observation replaces an older one. */
    public static final String UPSERT_DRIFT =
            "INSERT INTO dm_meta.schema_drift (dataset_id, version, columns, reason) VALUES (?, ?, ?::jsonb, ?) "
                    + "ON CONFLICT (dataset_id) DO UPDATE SET version = EXCLUDED.version, "
                    + "columns = EXCLUDED.columns, reason = EXCLUDED.reason, observed_at = now()";

    public static final String SET_STATE_DRIFT =
            "UPDATE dm_meta.dataset SET state = 'SCHEMA_DRIFT' WHERE dataset_id = ?";

    public static final String PENDING_DRIFT =
            "SELECT d.version, e.c->>'name', e.c->>'type', (e.c->>'nullable')::boolean "
                    + "FROM dm_meta.schema_drift d "
                    + "CROSS JOIN LATERAL jsonb_array_elements(d.columns) WITH ORDINALITY AS e(c, ord) "
                    + "WHERE d.dataset_id = ? ORDER BY e.ord";

    public static final String DELETE_DRIFT = "DELETE FROM dm_meta.schema_drift WHERE dataset_id = ?";

    public static final String SET_STATE_ACTIVE =
            "UPDATE dm_meta.dataset SET state = 'ACTIVE' WHERE dataset_id = ?";

    /** Columns as the JSON array stored in {@code schema_version.columns}. */
    public static String columnsJson(List<ColumnDef> columns) {
        return columns.stream()
                .map(c -> "{\"name\":" + jsonString(c.name())
                        + ",\"type\":" + jsonString(c.type().name())
                        + ",\"nullable\":" + c.nullable() + "}")
                .collect(Collectors.joining(",", "[", "]"));
    }

    private static String jsonString(String s) {
        // column names and enum names are validated to [A-Za-z0-9_], so no escaping is needed
        return "\"" + s + "\"";
    }
}
