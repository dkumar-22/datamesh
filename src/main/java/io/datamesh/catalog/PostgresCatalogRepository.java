package io.datamesh.catalog;

import io.datamesh.sink.DatasetSql;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

/**
 * JDBC implementation of {@link CatalogRepository}. All SQL text lives in {@link CatalogSql} and
 * {@link DatasetSql}, where it is executed against a real PostgreSQL in tests; this class only binds
 * parameters and manages the transaction.
 *
 * <p>{@link #registerSchema} runs dataset creation, raw-table creation, schema-version insert and view
 * rebuild in one transaction under a per-dataset advisory lock, so readers never see a half-applied
 * change and two application instances cannot interleave on the same dataset.
 */
public final class PostgresCatalogRepository implements CatalogRepository {

    private final DataSource dataSource;

    public PostgresCatalogRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public Optional<SchemaVersion> latestSchema(String datasetId) {
        try (Connection c = dataSource.getConnection();
                PreparedStatement ps = c.prepareStatement(CatalogSql.LATEST_SCHEMA)) {
            ps.setString(1, datasetId);
            ps.setString(2, datasetId);
            return readSchema(ps);
        } catch (SQLException e) {
            throw new CatalogException("Reading schema of " + datasetId, e);
        }
    }

    @Override
    public void registerSchema(DatasetRef ref, SchemaVersion version) {
        inTransaction(ref.datasetId(), c -> {
            try (PreparedStatement ps = c.prepareStatement(CatalogSql.INSERT_DATASET)) {
                ps.setString(1, ref.datasetId());
                ps.setString(2, ref.sourceId());
                ps.setString(3, ref.table());
                ps.executeUpdate();
            }
            try (Statement st = c.createStatement()) {
                st.execute(DatasetSql.createRawTable(ref.datasetId()));
            }
            try (PreparedStatement ps = c.prepareStatement(CatalogSql.INSERT_SCHEMA_VERSION)) {
                ps.setString(1, ref.datasetId());
                ps.setInt(2, version.version());
                ps.setString(3, CatalogSql.columnsJson(version.columns()));
                // 0 rows = another instance registered this version first; the view below is
                // rebuilt from our columns, which are identical when both saw the same stream.
                ps.executeUpdate();
            }
            try (Statement st = c.createStatement()) {
                st.execute(DatasetSql.dropView(ref.datasetId()));
                st.execute(DatasetSql.createView(ref.datasetId(), version.columns()));
            }
        });
    }

    @Override
    public void markDrift(DatasetRef ref, SchemaVersion observed, String reason) {
        inTransaction(ref.datasetId(), c -> {
            try (PreparedStatement ps = c.prepareStatement(CatalogSql.UPSERT_DRIFT)) {
                ps.setString(1, ref.datasetId());
                ps.setInt(2, observed.version());
                ps.setString(3, CatalogSql.columnsJson(observed.columns()));
                ps.setString(4, reason);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = c.prepareStatement(CatalogSql.SET_STATE_DRIFT)) {
                ps.setString(1, ref.datasetId());
                ps.executeUpdate();
            }
        });
    }

    @Override
    public Optional<SchemaVersion> pendingDrift(String datasetId) {
        try (Connection c = dataSource.getConnection();
                PreparedStatement ps = c.prepareStatement(CatalogSql.PENDING_DRIFT)) {
            ps.setString(1, datasetId);
            return readSchema(ps);
        } catch (SQLException e) {
            throw new CatalogException("Reading pending drift of " + datasetId, e);
        }
    }

    @Override
    public void clearDrift(String datasetId) {
        inTransaction(datasetId, c -> {
            try (PreparedStatement ps = c.prepareStatement(CatalogSql.DELETE_DRIFT)) {
                ps.setString(1, datasetId);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = c.prepareStatement(CatalogSql.SET_STATE_ACTIVE)) {
                ps.setString(1, datasetId);
                ps.executeUpdate();
            }
        });
    }

    private static Optional<SchemaVersion> readSchema(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            int version = 0;
            List<ColumnDef> columns = new ArrayList<>();
            while (rs.next()) {
                version = rs.getInt(1);
                columns.add(new ColumnDef(rs.getString(2), SqlType.valueOf(rs.getString(3)), rs.getBoolean(4)));
            }
            return columns.isEmpty() ? Optional.empty() : Optional.of(new SchemaVersion(version, columns));
        }
    }

    @FunctionalInterface
    private interface Work {
        void run(Connection c) throws SQLException;
    }

    private void inTransaction(String datasetId, Work work) {
        try (Connection c = dataSource.getConnection()) {
            boolean previous = c.getAutoCommit();
            c.setAutoCommit(false);
            try {
                try (PreparedStatement lock = c.prepareStatement(CatalogSql.LOCK_DATASET)) {
                    lock.setString(1, datasetId);
                    lock.execute();
                }
                work.run(c);
                c.commit();
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(previous);
            }
        } catch (SQLException e) {
            throw new CatalogException("Catalog update failed for " + datasetId, e);
        }
    }
}
