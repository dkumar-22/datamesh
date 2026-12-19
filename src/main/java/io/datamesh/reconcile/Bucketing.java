package io.datamesh.reconcile;

/** Assigns a row key to one of N buckets. Source and sink must agree, so it depends only on the key text. */
public final class Bucketing {

    private Bucketing() {}

    public static int bucketOf(String key, int buckets) {
        if (buckets < 1) {
            throw new IllegalArgumentException("buckets must be >= 1");
        }
        long h = Digest.rowHash(key, "");
        return (int) Long.remainderUnsigned(h, buckets);
    }
}
