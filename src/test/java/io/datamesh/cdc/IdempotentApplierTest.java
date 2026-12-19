package io.datamesh.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class IdempotentApplierTest {

    private final InMemoryStateStore store = new InMemoryStateStore();
    private final IdempotentApplier applier = new IdempotentApplier(store);

    private static ChangeEvent event(String key, Op op, long lsn, String name) {
        Map<String, Object> after = name == null ? null : Map.of("id", key, "name", name);
        return new ChangeEvent("pg", "public.customers", "id=" + key, op, null, after,
                Position.postgres(lsn), 0, op == Op.SNAPSHOT_READ);
    }

    @Test
    void firstEventIsApplied() {
        assertEquals(WriteOutcome.APPLIED, applier.apply(event("1", Op.CREATE, 10, "Asha")));
        RowState state = store.get("pg/public.customers/id=1").orElseThrow();
        assertEquals("Asha", state.data().get("name"));
        assertFalse(state.deleted());
    }

    @Test
    void redeliveredEventIsADuplicateAndChangesNothing() {
        ChangeEvent e = event("1", Op.CREATE, 10, "Asha");
        applier.apply(e);
        assertEquals(WriteOutcome.DUPLICATE, applier.apply(e));
        assertEquals(1, store.size());
    }

    @Test
    void olderEventArrivingAfterNewerOneIsStale() {
        applier.apply(event("1", Op.UPDATE, 30, "Asha Rao"));
        assertEquals(WriteOutcome.STALE, applier.apply(event("1", Op.CREATE, 10, "Asha")));
        assertEquals("Asha Rao", store.get("pg/public.customers/id=1").orElseThrow().data().get("name"));
    }

    @Test
    void deleteLeavesATombstoneSoOldEventsCannotResurrectTheRow() {
        applier.apply(event("1", Op.CREATE, 10, "Asha"));
        applier.apply(event("1", Op.DELETE, 20, null));
        assertTrue(store.get("pg/public.customers/id=1").orElseThrow().deleted());

        // A replayed older update must NOT bring the row back.
        assertEquals(WriteOutcome.STALE, applier.apply(event("1", Op.UPDATE, 15, "Asha v2")));
        assertTrue(store.get("pg/public.customers/id=1").orElseThrow().deleted());
    }

    @Test
    void rowCanBeRecreatedAfterDeleteByANewerInsert() {
        applier.apply(event("1", Op.DELETE, 20, null));
        assertEquals(WriteOutcome.APPLIED, applier.apply(event("1", Op.CREATE, 25, "Asha again")));
        assertFalse(store.get("pg/public.customers/id=1").orElseThrow().deleted());
    }

    @Test
    void snapshotReadThenStreamingUpdateAppliesInOrder() {
        applier.apply(event("1", Op.SNAPSHOT_READ, 100, "Asha"));
        assertEquals(WriteOutcome.APPLIED, applier.apply(event("1", Op.UPDATE, 150, "Asha Rao")));
        // The snapshot row re-delivered after streaming started is stale, not a regression.
        assertEquals(WriteOutcome.STALE, applier.apply(event("1", Op.SNAPSHOT_READ, 100, "Asha")));
        assertEquals("Asha Rao", store.get("pg/public.customers/id=1").orElseThrow().data().get("name"));
    }

    @Test
    void nonDeleteEventWithoutAfterImageIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> applier.apply(event("1", Op.UPDATE, 10, null)));
    }

    /**
     * The core property: no matter how events are duplicated, replayed or reordered, the final state
     * equals the state from applying the unique events once, in log order.
     */
    @Test
    void finalStateIsIndependentOfDuplicationReplayAndReordering() {
        Random rnd = new Random(42);
        List<ChangeEvent> log = new ArrayList<>();
        long lsn = 1;
        for (int i = 0; i < 400; i++) {
            String key = String.valueOf(rnd.nextInt(15));
            Op op = switch (rnd.nextInt(4)) {
                case 0 -> Op.CREATE;
                case 1, 2 -> Op.UPDATE;
                default -> Op.DELETE;
            };
            log.add(event(key, op, lsn++, op == Op.DELETE ? null : "v" + i));
        }

        InMemoryStateStore expected = new InMemoryStateStore();
        IdempotentApplier inOrder = new IdempotentApplier(expected);
        log.forEach(inOrder::apply);

        // Chaotic delivery: replay the whole log twice, with extra random duplicates, fully shuffled.
        List<ChangeEvent> chaos = new ArrayList<>(log);
        chaos.addAll(log);
        for (int i = 0; i < 300; i++) {
            chaos.add(log.get(rnd.nextInt(log.size())));
        }
        Collections.shuffle(chaos, rnd);

        InMemoryStateStore actual = new InMemoryStateStore();
        IdempotentApplier chaotic = new IdempotentApplier(actual);
        chaos.forEach(chaotic::apply);

        assertEquals(expected.size(), actual.size());
        for (ChangeEvent e : log) {
            assertEquals(expected.get(e.rowId()), actual.get(e.rowId()), "row " + e.rowId());
        }
    }

    @Test
    void nullColumnValuesSurviveTheDefensiveCopy() {
        Map<String, Object> after = new HashMap<>();
        after.put("id", "1");
        after.put("email", null); // a NULL column
        ChangeEvent e = new ChangeEvent("pg", "public.customers", "id=1", Op.CREATE, null, after,
                Position.postgres(1), 0, false);
        applier.apply(e);
        assertTrue(store.get(e.rowId()).orElseThrow().data().containsKey("email"));
    }

    @Test
    void sameTableInTwoSourcesNeverCollides() {
        ChangeEvent a = event("1", Op.CREATE, 10, "from-a");
        ChangeEvent b = new ChangeEvent("other_src", a.table(), a.key(), Op.CREATE, null, a.after(), Position.postgres(5), 0, false);
        assertFalse(a.rowId().equals(b.rowId()));
        applier.apply(a);
        assertEquals(WriteOutcome.APPLIED, applier.apply(b), "an older position in another source is a different row");
        assertEquals(2, store.size());
    }
}
