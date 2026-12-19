package io.datamesh.reconcile;

import java.util.List;
import java.util.Map;

/**
 * @param status CLEAN: every bucket matched. DIVERGED: at least one bucket differed. INCOMPLETE: some
 *     buckets could not be checked, so absence of a divergence proves nothing about them.
 * @param unchecked bucket to reason for buckets whose comparison failed
 */
public record ReconcileReport(Status status, int buckets, List<Divergence> divergences,
        Map<Integer, String> unchecked) {

    public enum Status { CLEAN, DIVERGED, INCOMPLETE }
}
