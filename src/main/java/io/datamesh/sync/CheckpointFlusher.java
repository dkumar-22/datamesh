package io.datamesh.sync;

import io.datamesh.cdc.Position;
import io.datamesh.sync.CheckpointTracker.Checkpoint;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodically persists {@link CheckpointTracker} deltas. A failure is logged and retried on the next
 * tick; it never propagates into the consumer because checkpoints are informational.
 */
@Component
public class CheckpointFlusher {

    private static final Logger log = LoggerFactory.getLogger(CheckpointFlusher.class);

    private final CheckpointTracker tracker;
    private final DataSource dataSource;

    public CheckpointFlusher(CheckpointTracker tracker, DataSource dataSource) {
        this.tracker = tracker;
        this.dataSource = dataSource;
    }

    @Scheduled(fixedDelayString = "${datamesh.sink.checkpoint-flush-ms:5000}")
    public void flush() {
        List<Checkpoint> batch = tracker.drainDirty();
        if (batch.isEmpty()) {
            return;
        }
        try (Connection c = dataSource.getConnection()) {
            boolean previous = c.getAutoCommit();
            c.setAutoCommit(false);
            try (PreparedStatement ps = c.prepareStatement(CheckpointSql.UPSERT)) {
                for (Checkpoint cp : batch) {
                    ps.setString(1, cp.datasetId());
                    ps.setString(2, cp.phase().name());
                    ps.setLong(3, cp.appliedDelta());
                    Position p = cp.lastPosition();
                    if (p == null) {
                        ps.setNull(4, Types.BIGINT);
                        ps.setNull(5, Types.BIGINT);
                        ps.setNull(6, Types.BIGINT);
                    } else {
                        ps.setLong(4, p.major());
                        ps.setLong(5, p.minor());
                        ps.setLong(6, p.tiebreak());
                    }
                    ps.addBatch();
                }
                ps.executeBatch();
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(previous);
            }
        } catch (SQLException | RuntimeException e) {
            tracker.restore(batch);
            log.warn("Checkpoint flush failed, will retry: {}", e.toString());
        }
    }
}
