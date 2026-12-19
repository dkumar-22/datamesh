package io.datamesh.catalog;

/**
 * Read model for the dataset listing endpoint.
 *
 * <p>{@code seconds_since_last_change} is the age of the last progress flush, i.e. time since the sink
 * last applied a change to the dataset. It is <b>not</b> replication lag: a quiet source looks "old" while
 * being perfectly current. True end-to-end lag is the {@code datamesh.cdc.lag} metric, which compares
 * the source commit time with apply time.
 */
public final class DatasetCatalogSql {

    private DatasetCatalogSql() {}

    public static final String LIST =
            "SELECT d.dataset_id, d.source_id, d.source_table, d.state, "
                    + "(SELECT max(v.version) FROM dm_meta.schema_version v WHERE v.dataset_id = d.dataset_id) AS schema_version, "
                    + "c.phase, COALESCE(c.events_applied, 0) AS events_applied, "
                    + "floor(extract(epoch FROM (now() - c.updated_at)))::bigint AS seconds_since_last_change, "
                    + "dr.reason AS pending_drift "
                    + "FROM dm_meta.dataset d "
                    + "LEFT JOIN dm_meta.checkpoint c ON c.dataset_id = d.dataset_id "
                    + "LEFT JOIN dm_meta.schema_drift dr ON dr.dataset_id = d.dataset_id "
                    + "ORDER BY d.dataset_id";
}
