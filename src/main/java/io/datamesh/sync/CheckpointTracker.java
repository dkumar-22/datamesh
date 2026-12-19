package io.datamesh.sync;

import io.datamesh.cdc.Position;
import io.datamesh.cdc.WriteOutcome;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Aggregates per-dataset sync progress in memory so the hot path never writes to the catalog.
 *
 * <p>A flush persists the <b>delta</b> since the previous flush, and the database adds it to the stored
 * total ({@link CheckpointSql#UPSERT}). Persisting a cumulative count instead would reset the stored
 * total to zero on every restart.
 *
 * <p>Progress is <b>informational</b>: correctness never depends on it, because the committed Kafka
 * offset and per-row positions are the source of truth. A lost checkpoint costs a stale dashboard, not
 * data.
 *
 * <p>Phase is {@code SNAPSHOT} while a dataset has only seen snapshot reads and becomes
 * {@code STREAMING} on its first live change. The database keeps it there ({@code STREAMING} never
 * reverts), so a restart that replays snapshot reads cannot move a dataset backwards.
 */
public final class CheckpointTracker {

    public enum Phase { SNAPSHOT, STREAMING }

    /** Progress since the last flush for one dataset. {@code lastPosition} is null if nothing applied. */
    public record Checkpoint(String datasetId, Phase phase, long appliedDelta, Position lastPosition) {}

    private static final class State {
        Phase phase = Phase.SNAPSHOT;
        long delta;
        Position last;
        boolean dirty;
    }

    private final Map<String, State> states = new HashMap<>();

    public synchronized void record(String datasetId, boolean snapshotRead, WriteOutcome outcome, Position position) {
        State s = states.computeIfAbsent(datasetId, k -> new State());
        if (!snapshotRead && s.phase == Phase.SNAPSHOT) {
            s.phase = Phase.STREAMING;
            s.dirty = true;
        }
        if (outcome == WriteOutcome.APPLIED) {
            s.delta++;
            if (s.last == null || position.isAfter(s.last)) {
                s.last = position;
            }
            s.dirty = true;
        }
    }

    /** Returns datasets with unflushed progress and resets their deltas. */
    public synchronized List<Checkpoint> drainDirty() {
        List<Checkpoint> out = new ArrayList<>();
        states.forEach((id, s) -> {
            if (s.dirty) {
                out.add(new Checkpoint(id, s.phase, s.delta, s.last));
                s.delta = 0;
                s.dirty = false;
            }
        });
        return out;
    }

    /** After a failed flush: add the drained deltas back so the next flush retries them. */
    public synchronized void restore(List<Checkpoint> failed) {
        for (Checkpoint c : failed) {
            State s = states.computeIfAbsent(c.datasetId(), k -> new State());
            s.delta += c.appliedDelta();
            if (c.lastPosition() != null && (s.last == null || c.lastPosition().isAfter(s.last))) {
                s.last = c.lastPosition();
            }
            if (c.phase() == Phase.STREAMING) {
                s.phase = Phase.STREAMING;
            }
            s.dirty = true;
        }
    }
}
