package io.datamesh.connector;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Decides when a failed connector may be restarted automatically.
 *
 * <p>Two protections against restart storms:
 *
 * <ol>
 *   <li><b>Exponential backoff with a hard cap on attempts.</b> A connector failing for a permanent
 *       reason (wrong password, purged binlog) must not be restarted forever, hammering the source
 *       database. Once attempts are exhausted a human has to look.
 *   <li><b>A stability window before the budget resets.</b> A connector that runs for five seconds and
 *       fails again is flapping, not healed. The budget only resets after it has stayed healthy for
 *       {@code stableAfter} since the last restart.
 * </ol>
 */
public final class RestartPolicy {

    private record State(int attempts, Instant lastAttempt) {}

    private final int maxAttempts;
    private final Duration baseBackoff;
    private final Duration maxBackoff;
    private final Duration stableAfter;
    private final Map<String, State> states = new HashMap<>();

    public RestartPolicy(int maxAttempts, Duration baseBackoff, Duration maxBackoff, Duration stableAfter) {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        this.maxAttempts = maxAttempts;
        this.baseBackoff = baseBackoff;
        this.maxBackoff = maxBackoff;
        this.stableAfter = stableAfter;
    }

    public synchronized boolean shouldRestart(String connector, Instant now) {
        State s = states.get(connector);
        if (s == null) {
            return true;
        }
        if (s.attempts() >= maxAttempts) {
            return false;
        }
        return !now.isBefore(s.lastAttempt().plus(backoff(s.attempts())));
    }

    public synchronized void recordAttempt(String connector, Instant now) {
        State s = states.get(connector);
        states.put(connector, new State(s == null ? 1 : s.attempts() + 1, now));
    }

    /** Call on every observation of a healthy connector; forgets past failures once it has been stable long enough. */
    public synchronized void recordHealthy(String connector, Instant now) {
        State s = states.get(connector);
        if (s != null && !now.isBefore(s.lastAttempt().plus(stableAfter))) {
            states.remove(connector);
        }
    }

    public synchronized boolean exhausted(String connector) {
        State s = states.get(connector);
        return s != null && s.attempts() >= maxAttempts;
    }

    private Duration backoff(int attemptsSoFar) {
        long factor = 1L << Math.min(attemptsSoFar - 1, 20);
        Duration d = baseBackoff.multipliedBy(factor);
        return d.compareTo(maxBackoff) > 0 ? maxBackoff : d;
    }
}
