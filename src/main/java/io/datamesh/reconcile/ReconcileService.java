package io.datamesh.reconcile;

import io.datamesh.catalog.CatalogRepository;
import io.datamesh.catalog.DatasetRef;
import io.datamesh.catalog.SchemaVersion;
import io.datamesh.distrib.JobConfig;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Function;
import javax.sql.DataSource;

/**
 * Wires the {@link Reconciler} to real databases: the upstream PostgreSQL table on one side, the sink's raw
 * table on the other. Everything that decides what is compared lives in {@link ReconcileSql}.
 */
public final class ReconcileService {

    private final CatalogRepository catalog;
    private final DataSource sink;
    private final Function<String, DataSource> sourceFor;
    private final JobConfig jobConfig;
    private final int workers;
    private final int defaultBuckets;
    private final int maxBuckets;
    private final int queryTimeoutSeconds;

    public ReconcileService(CatalogRepository catalog, DataSource sink, Function<String, DataSource> sourceFor,
            JobConfig jobConfig, int workers, int defaultBuckets, int maxBuckets, int queryTimeoutSeconds) {
        this.catalog = catalog;
        this.sink = sink;
        this.sourceFor = sourceFor;
        this.jobConfig = jobConfig;
        this.workers = workers;
        this.defaultBuckets = defaultBuckets;
        this.maxBuckets = maxBuckets;
        this.queryTimeoutSeconds = queryTimeoutSeconds;
    }

    /**
     * @param table qualified upstream name, for example {@code public.customers}
     * @param buckets null for the default
     * @throws NoSuchElementException if the dataset has no registered schema (nothing was ever captured)
     * @throws IllegalArgumentException for a bad bucket count, an unconfigured source or a table without a key
     */
    public ReconcileReport reconcile(String sourceId, String table, Integer buckets) throws Exception {
        int n = buckets == null ? defaultBuckets : buckets;
        if (n < 1 || n > maxBuckets) {
            throw new IllegalArgumentException("buckets must be between 1 and " + maxBuckets);
        }
        DatasetRef ref = DatasetRef.of(sourceId, table);
        SchemaVersion schema = catalog.latestSchema(ref.datasetId())
                .orElseThrow(() -> new NoSuchElementException("No dataset " + ref.datasetId()));
        DataSource source = sourceFor.apply(sourceId);

        List<String> keyColumns = primaryKey(source, table);
        List<String> content = ReconcileSql.comparableColumns(schema);
        RowSource up = new JdbcRowSource(source, ReconcileSql.sourceRows(table, keyColumns, content), queryTimeoutSeconds);
        RowSource down = new JdbcRowSource(sink, ReconcileSql.sinkRows(ref.datasetId(), content), queryTimeoutSeconds);
        return new Reconciler(up, down, jobConfig, workers).reconcile(ref.datasetId(), n);
    }

    private static List<String> primaryKey(DataSource source, String table) throws Exception {
        try (Connection c = source.getConnection(); PreparedStatement ps = c.prepareStatement(ReconcileSql.primaryKeyColumns())) {
            ps.setString(1, table);
            List<String> keys = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    keys.add(rs.getString(1));
                }
            }
            if (keys.isEmpty()) {
                throw new IllegalArgumentException("Table " + table + " has no primary key, so it cannot be reconciled");
            }
            return keys;
        }
    }
}
