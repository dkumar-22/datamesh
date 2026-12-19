package io.datamesh.distrib;

import java.util.Map;

/**
 * Outcome of a job. Results of completed fragments are kept even when the job failed or was cancelled,
 * so partial work is never thrown away.
 *
 * @param failures fragment to the last error message, for fragments that did not complete
 */
public record JobResult<R>(Status status, Map<Integer, R> results, Map<Integer, String> failures) {

    public enum Status { COMPLETED, FAILED, CANCELLED }

    public JobResult {
        results = Map.copyOf(results);
        failures = Map.copyOf(failures);
    }
}
