package io.datamesh.reconcile;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import javax.sql.DataSource;

/**
 * Reads canonical (key, content) pairs for one bucket with a query from {@link ReconcileSql}. One instance
 * per side. Rows are streamed with a fetch size so a large bucket never sits in memory, except in
 * {@link #rows}, which is capped because it is only used to explain a bucket that already failed its digest.
 */
public final class JdbcRowSource implements RowSource {

    static final int MAX_DETAIL_ROWS = 200_000;
    private static final int FETCH_SIZE = 2_000;

    private final DataSource dataSource;
    private final String sql;
    private final int timeoutSeconds;

    public JdbcRowSource(DataSource dataSource, String sql, int timeoutSeconds) {
        this.dataSource = dataSource;
        this.sql = sql;
        this.timeoutSeconds = timeoutSeconds;
    }

    @Override
    public Digest digest(String datasetId, int bucket, int buckets) throws SQLException {
        Digest[] acc = {Digest.EMPTY};
        scan(bucket, buckets, (k, c) -> acc[0] = acc[0].plus(k, c));
        return acc[0];
    }

    @Override
    public Map<String, String> rows(String datasetId, int bucket, int buckets) throws SQLException {
        Map<String, String> out = new HashMap<>();
        scan(bucket, buckets, (k, c) -> {
            if (out.size() >= MAX_DETAIL_ROWS) {
                throw new IllegalStateException("bucket " + bucket + " has more than " + MAX_DETAIL_ROWS
                        + " rows; use more buckets");
            }
            out.put(k, c);
        });
        return out;
    }

    private interface Row {
        void accept(String key, String content);
    }

    private void scan(int bucket, int buckets, Row row) throws SQLException {
        try (Connection c = dataSource.getConnection()) {
            // PostgreSQL only honours the fetch size inside a transaction.
            c.setAutoCommit(false);
            c.setReadOnly(true);
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setFetchSize(FETCH_SIZE);
                ps.setQueryTimeout(timeoutSeconds);
                ps.setInt(1, buckets);
                ps.setInt(2, bucket);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        row.accept(rs.getString(1), rs.getString(2));
                    }
                }
            } finally {
                c.rollback();
            }
        }
    }
}
