package io.datamesh.reconcile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.datamesh.distrib.JobConfig;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ReconcilerTest {

    private static final JobConfig CONFIG = new JobConfig(4, 3, Duration.ofSeconds(5), Duration.ofMillis(1), 100);

    /** In-memory table: canonical key to canonical content. Optionally fails the first N digest calls. */
    private static final class FakeSide implements RowSource {
        final Map<String, String> rows = new HashMap<>();
        final AtomicInteger failuresLeft = new AtomicInteger();
        final Set<Integer> alwaysFailBuckets;

        FakeSide() {
            this(Set.of());
        }

        FakeSide(Set<Integer> alwaysFailBuckets) {
            this.alwaysFailBuckets = alwaysFailBuckets;
        }

        public Digest digest(String ds, int bucket, int buckets) {
            if (alwaysFailBuckets.contains(bucket) || failuresLeft.getAndDecrement() > 0) {
                throw new IllegalStateException("connection reset");
            }
            Digest d = Digest.EMPTY;
            for (var e : rows.entrySet()) {
                if (Bucketing.bucketOf(e.getKey(), buckets) == bucket) {
                    d = d.plus(e.getKey(), e.getValue());
                }
            }
            return d;
        }

        public Map<String, String> rows(String ds, int bucket, int buckets) {
            Map<String, String> out = new HashMap<>();
            rows.forEach((k, v) -> {
                if (Bucketing.bucketOf(k, buckets) == bucket) {
                    out.put(k, v);
                }
            });
            return out;
        }
    }

    private static FakeSide filled(int n) {
        FakeSide s = new FakeSide();
        for (int i = 0; i < n; i++) {
            s.rows.put("id=" + i, "{\"v\":" + i + "}");
        }
        return s;
    }

    private static void copy(FakeSide from, FakeSide to) {
        to.rows.putAll(from.rows);
    }

    @Test
    void identicalSidesAreClean() throws Exception {
        FakeSide up = filled(500);
        FakeSide down = new FakeSide();
        copy(up, down);
        ReconcileReport r = new Reconciler(up, down, CONFIG, 3).reconcile("pg__public__t", 16);
        assertEquals(ReconcileReport.Status.CLEAN, r.status());
        assertTrue(r.divergences().isEmpty());
    }

    @Test
    void emptyTablesAreClean() throws Exception {
        ReconcileReport r = new Reconciler(new FakeSide(), new FakeSide(), CONFIG, 1).reconcile("d", 4);
        assertEquals(ReconcileReport.Status.CLEAN, r.status());
    }

    @Test
    void missingExtraAndChangedRowsAreEachIdentified() throws Exception {
        FakeSide up = filled(300);
        FakeSide down = new FakeSide();
        copy(up, down);
        down.rows.remove("id=10");                // lost in transit
        down.rows.put("id=9999", "{\"v\":1}");    // phantom row
        down.rows.put("id=20", "{\"v\":-1}");     // stale content
        ReconcileReport r = new Reconciler(up, down, CONFIG, 2).reconcile("d", 8);
        assertEquals(ReconcileReport.Status.DIVERGED, r.status());
        var all = r.divergences();
        assertTrue(all.stream().anyMatch(d -> d.missingInSink().contains("id=10")));
        assertTrue(all.stream().anyMatch(d -> d.extraInSink().contains("id=9999")));
        assertTrue(all.stream().anyMatch(d -> d.contentDiffers().contains("id=20")));
        assertFalse(all.stream().anyMatch(d -> d.missingInSink().contains("id=11")));
    }

    @Test
    void onlyDifferingBucketsAreReported() throws Exception {
        FakeSide up = filled(200);
        FakeSide down = new FakeSide();
        copy(up, down);
        down.rows.remove("id=5");
        ReconcileReport r = new Reconciler(up, down, CONFIG, 2).reconcile("d", 16);
        assertEquals(1, r.divergences().size());
        assertEquals(Bucketing.bucketOf("id=5", 16), r.divergences().get(0).bucket());
    }

    @Test
    void transientReadFailuresAreRetriedAndStillClean() throws Exception {
        FakeSide up = filled(100);
        FakeSide down = new FakeSide();
        copy(up, down);
        down.failuresLeft.set(3);
        ReconcileReport r = new Reconciler(up, down, CONFIG, 3).reconcile("d", 8);
        assertEquals(ReconcileReport.Status.CLEAN, r.status());
    }

    @Test
    void unreadableBucketMakesReportIncompleteNotClean() throws Exception {
        FakeSide up = filled(100);
        FakeSide down = new FakeSide(Set.of(2));
        copy(up, down);
        ReconcileReport r = new Reconciler(up, down, CONFIG, 2).reconcile("d", 8);
        assertEquals(ReconcileReport.Status.INCOMPLETE, r.status());
        assertTrue(r.unchecked().containsKey(2));
    }

    @Test
    void hashIsOrderIndependentAndSeparatesKeyFromContent() {
        Digest a = Digest.EMPTY.plus("k1", "x").plus("k2", "y");
        Digest b = Digest.EMPTY.plus("k2", "y").plus("k1", "x");
        assertEquals(a, b);
        assertFalse(Digest.EMPTY.plus("ab", "c").equals(Digest.EMPTY.plus("a", "bc")));
    }

    @Test
    void bucketingIsStableAndInRange() {
        for (int i = 0; i < 1000; i++) {
            int b = Bucketing.bucketOf("id=" + i, 7);
            assertTrue(b >= 0 && b < 7);
            assertEquals(b, Bucketing.bucketOf("id=" + i, 7));
        }
        assertThrows(IllegalArgumentException.class, () -> Bucketing.bucketOf("x", 0));
    }
}
