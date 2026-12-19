package io.datamesh.reconcile;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Assigns a row key to one of N buckets. Both sides must agree, and they are different databases, so the
 * bucket is computed in SQL by each side as the first 32 bits of {@code md5(key)} read as an unsigned number,
 * modulo N. This class is the Java twin of {@link ReconcileSql#bucketExpr}; a test checks they agree.
 */
public final class Bucketing {

    private Bucketing() {}

    public static int bucketOf(String key, int buckets) {
        if (buckets < 1) {
            throw new IllegalArgumentException("buckets must be >= 1");
        }
        try {
            byte[] md5 = MessageDigest.getInstance("MD5").digest(key.getBytes(StandardCharsets.UTF_8));
            long first32 = ((md5[0] & 0xffL) << 24) | ((md5[1] & 0xffL) << 16) | ((md5[2] & 0xffL) << 8) | (md5[3] & 0xffL);
            return (int) (first32 % buckets);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 is required by the JDK", e);
        }
    }
}
