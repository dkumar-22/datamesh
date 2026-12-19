package io.datamesh.distrib;

import java.time.Duration;

/**
 * @param maxInFlight most fragments executing at once across all workers. This is the backpressure bound:
 *     the coordinator will not start a new fragment until one finishes.
 * @param maxAttempts attempts per fragment, including the first
 * @param fragmentTimeout wall-clock limit per attempt; a hung worker is abandoned and the fragment retried
 * @param retryBackoff base delay before a retry, doubled per attempt
 * @param workerFailureThreshold consecutive failures after which a worker is quarantined for the job
 */
public record JobConfig(int maxInFlight, int maxAttempts, Duration fragmentTimeout, Duration retryBackoff,
        int workerFailureThreshold) {

    public JobConfig {
        if (maxInFlight < 1 || maxAttempts < 1 || workerFailureThreshold < 1
                || fragmentTimeout == null || fragmentTimeout.isZero() || fragmentTimeout.isNegative()
                || retryBackoff == null || retryBackoff.isNegative()) {
            throw new IllegalArgumentException("Invalid job configuration");
        }
    }
}
