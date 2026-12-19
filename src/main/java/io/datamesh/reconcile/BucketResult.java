package io.datamesh.reconcile;

/** Comparison of one bucket. {@code matches} is the only field callers need to decide pass or fail. */
public record BucketResult(int bucket, Digest source, Digest sink) {

    public boolean matches() {
        return source.equals(sink);
    }
}
