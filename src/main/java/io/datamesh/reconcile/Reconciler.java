package io.datamesh.reconcile;

import io.datamesh.distrib.CancelToken;
import io.datamesh.distrib.Coordinator;
import io.datamesh.distrib.JobConfig;
import io.datamesh.distrib.JobResult;
import io.datamesh.distrib.Worker;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Verifies that the materialised copy of a dataset equals its upstream table. This is the safety net
 * behind the "no loss, no duplication" claim: CDC is trusted to be correct, and this proves it.
 *
 * <p>Phase 1 splits the key space into hash buckets and compares a cheap digest per bucket, in parallel
 * through the {@link Coordinator}. Phase 2 reads row-level detail only for buckets that differ, so a
 * healthy dataset costs one pass over each side and a diverged one pays extra only where needed.
 *
 * <p>Rows still in flight make a live comparison race: an update committed upstream but not yet applied
 * downstream looks like a divergence. Callers should therefore re-run a diverged bucket after a short
 * delay, or compare at a quiet moment; {@link #reconcile} itself reports what it saw.
 */
public final class Reconciler {

    private static final int MAX_LISTED_KEYS = 100;

    private final RowSource source;
    private final RowSource sink;
    private final JobConfig config;
    private final int workerCount;

    public Reconciler(RowSource source, RowSource sink, JobConfig config, int workerCount) {
        if (workerCount < 1) {
            throw new IllegalArgumentException("workerCount must be >= 1");
        }
        this.source = source;
        this.sink = sink;
        this.config = config;
        this.workerCount = workerCount;
    }

    public ReconcileReport reconcile(String datasetId, int buckets) throws Exception {
        List<Worker<BucketResult>> workers = new ArrayList<>();
        for (int i = 0; i < workerCount; i++) {
            workers.add(new DigestWorker("digest-" + i, datasetId, buckets));
        }
        JobResult<BucketResult> job = new Coordinator<>(workers, config).submit(buckets).result().get();

        Map<Integer, String> unchecked = new TreeMap<>(job.failures());
        List<Divergence> divergences = new ArrayList<>();
        for (BucketResult r : new TreeMap<>(job.results()).values()) {
            if (!r.matches()) {
                try {
                    divergences.add(explain(datasetId, r.bucket(), buckets));
                } catch (Exception e) {
                    unchecked.put(r.bucket(), "mismatch found but detail read failed: " + e.getMessage());
                }
            }
        }
        ReconcileReport.Status status = !unchecked.isEmpty() ? ReconcileReport.Status.INCOMPLETE
                : divergences.isEmpty() ? ReconcileReport.Status.CLEAN : ReconcileReport.Status.DIVERGED;
        return new ReconcileReport(status, buckets, divergences, unchecked);
    }

    private Divergence explain(String datasetId, int bucket, int buckets) throws Exception {
        Map<String, String> up = source.rows(datasetId, bucket, buckets);
        Map<String, String> down = sink.rows(datasetId, bucket, buckets);
        Set<String> missing = new TreeSet<>();
        Set<String> extra = new TreeSet<>();
        Set<String> differs = new TreeSet<>();
        up.forEach((k, v) -> {
            String other = down.get(k);
            if (other == null) {
                missing.add(k);
            } else if (!other.equals(v)) {
                differs.add(k);
            }
        });
        down.keySet().stream().filter(k -> !up.containsKey(k)).forEach(extra::add);
        boolean truncated = missing.size() > MAX_LISTED_KEYS || extra.size() > MAX_LISTED_KEYS
                || differs.size() > MAX_LISTED_KEYS;
        return new Divergence(bucket, cap(missing), cap(extra), cap(differs), truncated);
    }

    private static List<String> cap(Set<String> keys) {
        return keys.stream().limit(MAX_LISTED_KEYS).toList();
    }

    /** A worker reads both sides for one bucket. More workers means more concurrent connections, not more logic. */
    private final class DigestWorker implements Worker<BucketResult> {

        private final String name;
        private final String datasetId;
        private final int buckets;

        DigestWorker(String name, String datasetId, int buckets) {
            this.name = name;
            this.datasetId = datasetId;
            this.buckets = buckets;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public BucketResult execute(int fragment, CancelToken cancel) throws Exception {
            cancel.throwIfCancelled();
            Digest up = source.digest(datasetId, fragment, buckets);
            cancel.throwIfCancelled();
            Digest down = sink.digest(datasetId, fragment, buckets);
            return new BucketResult(fragment, up, down);
        }
    }
}
