package io.datamesh.reconcile;

import java.util.Map;

/**
 * One side of a comparison (the upstream database, or the materialised copy). Implementations scan rows
 * for a dataset and return the digest of those falling in the given bucket; a JDBC implementation would
 * stream with a fetch size rather than load the table.
 */
public interface RowSource {

    /** @return digest of the rows in {@code bucket}, where each row is (canonical key, canonical content) */
    Digest digest(String datasetId, int bucket, int buckets) throws Exception;

    /** Row-level detail for one bucket, used only to explain a mismatch: canonical key to content. */
    Map<String, String> rows(String datasetId, int bucket, int buckets) throws Exception;
}
