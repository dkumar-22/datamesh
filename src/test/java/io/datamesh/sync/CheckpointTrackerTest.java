package io.datamesh.sync;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.datamesh.cdc.Position;
import io.datamesh.cdc.WriteOutcome;
import io.datamesh.sync.CheckpointTracker.Checkpoint;
import io.datamesh.sync.CheckpointTracker.Phase;
import java.util.List;
import org.junit.jupiter.api.Test;

class CheckpointTrackerTest {

    private final CheckpointTracker tracker = new CheckpointTracker();

    @Test
    void snapshotReadsKeepTheDatasetInSnapshotPhase() {
        tracker.record("d", true, WriteOutcome.APPLIED, Position.postgres(10));
        tracker.record("d", true, WriteOutcome.APPLIED, Position.postgres(11));
        Checkpoint c = tracker.drainDirty().get(0);
        assertEquals(Phase.SNAPSHOT, c.phase());
        assertEquals(2L, c.appliedDelta());
        assertEquals(Position.postgres(11), c.lastPosition());
    }

    @Test
    void firstLiveChangeMovesToStreamingAndNeverBack() {
        tracker.record("d", true, WriteOutcome.APPLIED, Position.postgres(10));
        tracker.record("d", false, WriteOutcome.APPLIED, Position.postgres(20));
        tracker.record("d", true, WriteOutcome.APPLIED, Position.postgres(5)); // replayed snapshot read
        assertEquals(Phase.STREAMING, tracker.drainDirty().get(0).phase());
    }

    @Test
    void duplicatesAndStaleEventsAreNotCountedAsProgress() {
        tracker.record("d", false, WriteOutcome.APPLIED, Position.postgres(20));
        tracker.drainDirty();
        tracker.record("d", false, WriteOutcome.DUPLICATE, Position.postgres(20));
        tracker.record("d", false, WriteOutcome.STALE, Position.postgres(3));
        assertTrue(tracker.drainDirty().isEmpty(), "nothing new happened");
    }

    @Test
    void lastPositionOnlyMovesForward() {
        tracker.record("d", false, WriteOutcome.APPLIED, Position.postgres(30));
        tracker.record("d", false, WriteOutcome.APPLIED, Position.postgres(25)); // applied to a different row
        assertEquals(Position.postgres(30), tracker.drainDirty().get(0).lastPosition());
    }

    @Test
    void drainResetsTheDeltaSoFlushesAreIncremental() {
        tracker.record("d", false, WriteOutcome.APPLIED, Position.postgres(1));
        tracker.record("d", false, WriteOutcome.APPLIED, Position.postgres(2));
        assertEquals(2L, tracker.drainDirty().get(0).appliedDelta());
        tracker.record("d", false, WriteOutcome.APPLIED, Position.postgres(3));
        assertEquals(1L, tracker.drainDirty().get(0).appliedDelta());
    }

    @Test
    void failedFlushIsRetriedWithoutLosingOrDoubleCounting() {
        tracker.record("d", false, WriteOutcome.APPLIED, Position.postgres(1));
        List<Checkpoint> drained = tracker.drainDirty();
        tracker.record("d", false, WriteOutcome.APPLIED, Position.postgres(2)); // arrives during the failed flush
        tracker.restore(drained);
        Checkpoint c = tracker.drainDirty().get(0);
        assertEquals(2L, c.appliedDelta());
        assertEquals(Position.postgres(2), c.lastPosition());
    }

    @Test
    void datasetsAreTrackedIndependently() {
        tracker.record("a", true, WriteOutcome.APPLIED, Position.postgres(1));
        tracker.record("b", false, WriteOutcome.APPLIED, Position.postgres(2));
        assertEquals(2, tracker.drainDirty().size());
    }
}
