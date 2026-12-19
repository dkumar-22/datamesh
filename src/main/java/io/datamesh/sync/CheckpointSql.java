package io.datamesh.sync;

/**
 * Parameters: 1 dataset id, 2 phase, 3 applied delta, 4-6 last position (nullable).
 *
 * <p>The upsert adds the delta, never lets STREAMING revert to SNAPSHOT, and only moves the last
 * position forward, so flushes from a restarted or replaying process cannot make progress go backwards.
 */
public final class CheckpointSql {

    private CheckpointSql() {}

    public static final String UPSERT =
            "INSERT INTO dm_meta.checkpoint AS t "
                    + "(dataset_id, phase, events_applied, last_major, last_minor, last_tiebreak) "
                    + "VALUES (?, ?, ?, ?, ?, ?) "
                    + "ON CONFLICT (dataset_id) DO UPDATE SET "
                    + "phase = CASE WHEN t.phase = 'STREAMING' THEN 'STREAMING' ELSE EXCLUDED.phase END, "
                    + "events_applied = t.events_applied + EXCLUDED.events_applied, "
                    + "last_major = CASE WHEN EXCLUDED.last_major IS NOT NULL AND (t.last_major IS NULL OR "
                    + "(EXCLUDED.last_major, EXCLUDED.last_minor, EXCLUDED.last_tiebreak) > "
                    + "(t.last_major, t.last_minor, t.last_tiebreak)) THEN EXCLUDED.last_major ELSE t.last_major END, "
                    + "last_minor = CASE WHEN EXCLUDED.last_major IS NOT NULL AND (t.last_major IS NULL OR "
                    + "(EXCLUDED.last_major, EXCLUDED.last_minor, EXCLUDED.last_tiebreak) > "
                    + "(t.last_major, t.last_minor, t.last_tiebreak)) THEN EXCLUDED.last_minor ELSE t.last_minor END, "
                    + "last_tiebreak = CASE WHEN EXCLUDED.last_major IS NOT NULL AND (t.last_major IS NULL OR "
                    + "(EXCLUDED.last_major, EXCLUDED.last_minor, EXCLUDED.last_tiebreak) > "
                    + "(t.last_major, t.last_minor, t.last_tiebreak)) THEN EXCLUDED.last_tiebreak ELSE t.last_tiebreak END, "
                    + "updated_at = now()";
}
