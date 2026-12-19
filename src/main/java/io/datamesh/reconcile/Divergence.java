package io.datamesh.reconcile;

import java.util.List;

/** What differs inside one bucket that failed its digest check. Key lists are capped to bound memory. */
public record Divergence(int bucket, List<String> missingInSink, List<String> extraInSink,
        List<String> contentDiffers, boolean truncated) {}
