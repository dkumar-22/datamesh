package io.datamesh.connector;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class RestartPolicyTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    // 3 attempts, 30s base backoff capped at 100s, budget resets after 5 minutes of stability
    private final RestartPolicy policy =
            new RestartPolicy(3, Duration.ofSeconds(30), Duration.ofSeconds(100), Duration.ofMinutes(5));

    @Test
    void firstFailureMayBeRestartedImmediately() {
        assertTrue(policy.shouldRestart("dm-a", T0));
    }

    @Test
    void backsOffExponentiallyBetweenAttempts() {
        policy.recordAttempt("dm-a", T0);                                   // attempt 1
        assertFalse(policy.shouldRestart("dm-a", T0.plusSeconds(29)));      // base backoff 30s
        assertTrue(policy.shouldRestart("dm-a", T0.plusSeconds(30)));
        policy.recordAttempt("dm-a", T0.plusSeconds(30));                   // attempt 2
        assertFalse(policy.shouldRestart("dm-a", T0.plusSeconds(30 + 59))); // doubled: 60s
        assertTrue(policy.shouldRestart("dm-a", T0.plusSeconds(30 + 60)));
    }

    @Test
    void backoffIsCapped() {
        RestartPolicy p = new RestartPolicy(10, Duration.ofSeconds(30), Duration.ofSeconds(100), Duration.ofMinutes(5));
        for (int i = 0; i < 5; i++) {
            p.recordAttempt("dm-a", T0); // 5 attempts: uncapped backoff would be 30 * 2^4 = 480s
        }
        assertFalse(p.shouldRestart("dm-a", T0.plusSeconds(99)));
        assertTrue(p.shouldRestart("dm-a", T0.plusSeconds(100)));
    }

    @Test
    void givesUpAfterMaxAttemptsSoAHumanLooksAtIt() {
        policy.recordAttempt("dm-a", T0);
        policy.recordAttempt("dm-a", T0.plusSeconds(30));
        policy.recordAttempt("dm-a", T0.plusSeconds(90));
        assertTrue(policy.exhausted("dm-a"));
        assertFalse(policy.shouldRestart("dm-a", T0.plus(Duration.ofDays(1))));
    }

    @Test
    void aBriefHealthyBlipDoesNotResetTheBudgetBecauseThatIsFlapping() {
        policy.recordAttempt("dm-a", T0);
        policy.recordAttempt("dm-a", T0.plusSeconds(30));
        policy.recordHealthy("dm-a", T0.plusSeconds(40)); // only 10s after the last restart
        policy.recordAttempt("dm-a", T0.plusSeconds(100));
        assertTrue(policy.exhausted("dm-a")); // 3 attempts counted, not reset to 1
    }

    @Test
    void sustainedHealthResetsTheBudget() {
        policy.recordAttempt("dm-a", T0);
        policy.recordAttempt("dm-a", T0.plusSeconds(30));
        policy.recordHealthy("dm-a", T0.plusSeconds(30).plus(Duration.ofMinutes(5)));
        assertFalse(policy.exhausted("dm-a"));
        assertTrue(policy.shouldRestart("dm-a", T0.plus(Duration.ofMinutes(6))));
    }

    @Test
    void connectorsAreTrackedIndependently() {
        policy.recordAttempt("dm-a", T0);
        assertTrue(policy.shouldRestart("dm-b", T0));
    }

    @Test
    void rejectsNonsenseConfiguration() {
        assertThrows(IllegalArgumentException.class,
                () -> new RestartPolicy(0, Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofSeconds(1)));
    }
}
