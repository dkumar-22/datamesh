package io.datamesh.reconcile;

/**
 * Order-independent summary of a set of rows: how many, and the XOR of a 64-bit hash of each row's
 * (key, content). Equal digests mean the sets are equal with overwhelming probability; XOR makes the
 * result independent of scan order, so the source and the sink can be read in any order.
 */
public record Digest(long count, long hash) {

    public static final Digest EMPTY = new Digest(0, 0);

    public Digest plus(String key, String content) {
        return new Digest(count + 1, hash ^ rowHash(key, content));
    }

    /** FNV-1a over "key", a 0 separator, and "content", so ("ab","c") and ("a","bc") differ. */
    static long rowHash(String key, String content) {
        long h = 0xcbf29ce484222325L;
        for (byte b : key.getBytes(java.nio.charset.StandardCharsets.UTF_8)) {
            h = (h ^ (b & 0xff)) * 0x100000001b3L;
        }
        h = (h ^ 0) * 0x100000001b3L;
        for (byte b : content.getBytes(java.nio.charset.StandardCharsets.UTF_8)) {
            h = (h ^ (b & 0xff)) * 0x100000001b3L;
        }
        return h;
    }
}
