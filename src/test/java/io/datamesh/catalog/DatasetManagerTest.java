package io.datamesh.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class DatasetManagerTest {

    /** In-memory catalog that counts calls, to prove the hot path does no catalog I/O. */
    static final class FakeCatalog implements CatalogRepository {
        final Map<String, SchemaVersion> latest = new HashMap<>();
        final Map<String, SchemaVersion> drift = new HashMap<>();
        final List<String> calls = new ArrayList<>();

        public Optional<SchemaVersion> latestSchema(String id) {
            calls.add("latest");
            return Optional.ofNullable(latest.get(id));
        }
        public void registerSchema(DatasetRef ref, SchemaVersion v) {
            calls.add("register:" + v.version());
            latest.put(ref.datasetId(), v);
        }
        public void markDrift(DatasetRef ref, SchemaVersion v, String reason) {
            calls.add("drift");
            drift.put(ref.datasetId(), v);
        }
        public Optional<SchemaVersion> pendingDrift(String id) {
            return Optional.ofNullable(drift.get(id));
        }
        public void clearDrift(String id) {
            calls.add("clear");
            drift.remove(id);
        }
    }

    private static ColumnDef col(String n, SqlType t) {
        return new ColumnDef(n, t, false);
    }

    private final FakeCatalog catalog = new FakeCatalog();
    private final DatasetManager manager = new DatasetManager(catalog);
    private final DatasetRef ref = DatasetRef.of("pg_crm", "public.customers");
    private final List<ColumnDef> v1 = List.of(col("id", SqlType.INTEGER), col("email", SqlType.TEXT));

    @Test
    void registersFirstSchemaAsVersionOne() {
        manager.observe(ref, v1);
        assertEquals(1, catalog.latest.get(ref.datasetId()).version());
    }

    @Test
    void unchangedSchemaDoesNoCatalogIoAfterTheFirstBatch() {
        manager.observe(ref, v1);
        int before = catalog.calls.size();
        for (int i = 0; i < 1000; i++) {
            assertEquals(SchemaDecision.Kind.NO_CHANGE, manager.observe(ref, v1).kind());
        }
        assertEquals(before, catalog.calls.size());
    }

    @Test
    void additiveChangeBumpsVersion() {
        manager.observe(ref, v1);
        List<ColumnDef> v2 = List.of(col("id", SqlType.INTEGER), col("email", SqlType.TEXT), col("phone", SqlType.TEXT));
        manager.observe(ref, v2);
        assertEquals(2, catalog.latest.get(ref.datasetId()).version());
    }

    @Test
    void breakingChangeIsHeldNotApplied() {
        manager.observe(ref, v1);
        SchemaDecision d = manager.observe(ref, List.of(col("id", SqlType.INTEGER)));
        assertEquals(SchemaDecision.Kind.BREAKING, d.kind());
        assertEquals(1, catalog.latest.get(ref.datasetId()).version(), "current schema untouched");
        assertTrue(catalog.drift.containsKey(ref.datasetId()));
    }

    @Test
    void repeatedBreakingObservationsHitTheCatalogOnce() {
        manager.observe(ref, v1);
        List<ColumnDef> drifted = List.of(col("id", SqlType.INTEGER));
        manager.observe(ref, drifted);
        int before = catalog.calls.size();
        for (int i = 0; i < 500; i++) {
            manager.observe(ref, drifted);
        }
        assertEquals(before, catalog.calls.size());
    }

    @Test
    void acceptingDriftPromotesObservedSchemaAndClearsFlag() {
        manager.observe(ref, v1);
        manager.observe(ref, List.of(col("id", SqlType.INTEGER)));
        SchemaVersion accepted = manager.acceptDrift(ref);
        assertEquals(2, accepted.version());
        assertEquals(1, accepted.columns().size());
        assertTrue(catalog.drift.isEmpty());
    }

    @Test
    void acceptingWithNothingPendingFails() {
        manager.observe(ref, v1);
        assertThrows(NoSuchElementException.class, () -> manager.acceptDrift(ref));
    }
}
