package io.datamesh.sink;

import io.datamesh.catalog.DatasetNaming;
import io.datamesh.cdc.Position;
import io.datamesh.cdc.RowState;
import io.datamesh.cdc.StateStore;
import io.datamesh.cdc.WriteOutcome;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

/**
 * Durable {@link StateStore} backed by one raw table per dataset (see {@link DatasetSql}).
 *
 * <p>The conditional write is a single {@code INSERT .. ON CONFLICT DO UPDATE .. WHERE newer} statement:
 * the database arbitrates concurrent writers, so no application locking or read-modify-write exists.
 * A statement that changed nothing is classified as DUPLICATE or STALE with a follow-up read; that read
 * is only a label, because a row's stored position never moves backwards.
 *
 * <p>The dataset's table must already exist: the consumer registers the schema (creating the table)
 * before applying events. A missing table surfaces as a {@link StoreException}, which is an
 * infrastructure failure to retry, not bad data to dead-letter.
 */
public final class PostgresStateStore implements StateStore {

    private final DataSource dataSource;

    public PostgresStateStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    /** A row id is {@code sourceId/schema.table/key}; the key may itself contain slashes. */
    record Parsed(String datasetId, String rowKey) {}

    static Parsed parse(String rowId) {
        String[] p = rowId.split("/", 3);
        if (p.length != 3 || p[0].isEmpty() || p[1].isEmpty() || p[2].isEmpty()) {
            throw new IllegalArgumentException("Malformed row id: " + rowId);
        }
        return new Parsed(DatasetNaming.datasetId(p[0], p[1]), p[2]);
    }

    @Override
    public WriteOutcome putIfNewer(String rowId, RowState candidate) {
        Parsed id = parse(rowId);
        Position pos = candidate.position();
        try (Connection c = dataSource.getConnection()) {
            try (PreparedStatement ps = c.prepareStatement(DatasetSql.upsert(id.datasetId()))) {
                ps.setString(1, id.rowKey());
                if (candidate.deleted()) {
                    ps.setNull(2, Types.VARCHAR);
                } else {
                    ps.setString(2, JsonWriter.write(candidate.data()));
                }
                ps.setBoolean(3, candidate.deleted());
                ps.setLong(4, pos.major());
                ps.setLong(5, pos.minor());
                ps.setLong(6, pos.tiebreak());
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return WriteOutcome.APPLIED;
                    }
                }
            }
            try (PreparedStatement ps = c.prepareStatement(DatasetSql.selectPosition(id.datasetId()))) {
                ps.setString(1, id.rowKey());
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        // Conflict resolution rejected the write, so the row must exist. Treat as a
                        // retryable anomaly instead of guessing an outcome.
                        throw new StoreException("Write rejected but row not found: " + rowId, null);
                    }
                    Position stored = new Position(rs.getLong(3), rs.getLong(4), rs.getLong(5));
                    return stored.equals(pos) ? WriteOutcome.DUPLICATE : WriteOutcome.STALE;
                }
            }
        } catch (SQLException e) {
            throw new StoreException("Conditional write failed for " + rowId, e);
        }
    }

    @Override
    public Optional<RowState> get(String rowId) {
        Parsed id = parse(rowId);
        try (Connection c = dataSource.getConnection();
                PreparedStatement ps = c.prepareStatement(DatasetSql.selectPosition(id.datasetId()))) {
            ps.setString(1, id.rowKey());
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                String json = rs.getString(1);
                boolean deleted = rs.getBoolean(2);
                Position pos = new Position(rs.getLong(3), rs.getLong(4), rs.getLong(5));
                return Optional.of(new RowState(deleted ? null : JsonReader.readObject(json), deleted, pos));
            }
        } catch (SQLException e) {
            throw new StoreException("Read failed for " + rowId, e);
        }
    }

    /** Unsupported: row counts are per dataset (query the raw table), not global. */
    @Override
    public int size() {
        throw new UnsupportedOperationException("Use a per-dataset count against dm_raw instead");
    }
}
