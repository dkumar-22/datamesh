package io.datamesh.distrib;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class CoordinatorTest {

    private static final Duration GENEROUS = Duration.ofSeconds(10);

    private static JobConfig config(int inFlight, int attempts, Duration timeout, int threshold) {
        return new JobConfig(inFlight, attempts, timeout, Duration.ofMillis(1), threshold);
    }

    /** Worker whose behaviour per fragment is a lambda, so each test states exactly what fails. */
    private interface Body {
        Integer run(int fragment, CancelToken cancel) throws Exception;
    }

    private static Worker<Integer> worker(String name, Body body) {
        return new Worker<>() {
            public String name() {
                return name;
            }

            public Integer execute(int fragment, CancelToken cancel) throws Exception {
                return body.run(fragment, cancel);
            }
        };
    }

    private static JobResult<Integer> await(JobHandle<Integer> h) throws Exception {
        return h.result().get(20, TimeUnit.SECONDS);
    }

    @Test
    void allFragmentsComplete() throws Exception {
        var c = new Coordinator<>(List.of(worker("a", (f, t) -> f * 2), worker("b", (f, t) -> f * 2)),
                config(4, 3, GENEROUS, 3));
        JobResult<Integer> r = await(c.submit(20));
        assertEquals(JobResult.Status.COMPLETED, r.status());
        assertEquals(20, r.results().size());
        for (int i = 0; i < 20; i++) {
            assertEquals(i * 2, r.results().get(i));
        }
    }

    @Test
    void zeroFragmentsCompletesImmediately() throws Exception {
        var c = new Coordinator<>(List.of(worker("a", (f, t) -> 1)), config(1, 1, GENEROUS, 1));
        JobResult<Integer> r = await(c.submit(0));
        assertEquals(JobResult.Status.COMPLETED, r.status());
        assertTrue(r.results().isEmpty());
    }

    @Test
    void neverExceedsMaxInFlight() throws Exception {
        AtomicInteger running = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        Body body = (f, t) -> {
            int now = running.incrementAndGet();
            peak.accumulateAndGet(now, Math::max);
            Thread.sleep(15);
            running.decrementAndGet();
            return f;
        };
        var c = new Coordinator<>(List.of(worker("a", body), worker("b", body), worker("c", body)),
                config(3, 1, GENEROUS, 1));
        JobResult<Integer> r = await(c.submit(40));
        assertEquals(JobResult.Status.COMPLETED, r.status());
        assertTrue(peak.get() <= 3, "peak concurrency was " + peak.get());
        assertTrue(peak.get() >= 2, "expected some parallelism, peak was " + peak.get());
    }

    @Test
    void transientFailureIsRetriedAndSucceeds() throws Exception {
        Map<Integer, AtomicInteger> calls = new ConcurrentHashMap<>();
        Body flaky = (f, t) -> {
            if (calls.computeIfAbsent(f, k -> new AtomicInteger()).incrementAndGet() < 3) {
                throw new IllegalStateException("transient");
            }
            return f;
        };
        var c = new Coordinator<>(List.of(worker("a", flaky)), config(2, 5, GENEROUS, 100));
        JobResult<Integer> r = await(c.submit(6));
        assertEquals(JobResult.Status.COMPLETED, r.status());
        assertEquals(3, calls.get(0).get());
    }

    @Test
    void failureIsReassignedToAnotherWorker() throws Exception {
        Body broken = (f, t) -> {
            throw new IllegalStateException("disk gone");
        };
        var c = new Coordinator<>(List.of(worker("bad", broken), worker("good", (f, t) -> f)),
                config(2, 4, GENEROUS, 100));
        JobResult<Integer> r = await(c.submit(10));
        assertEquals(JobResult.Status.COMPLETED, r.status());
        assertEquals(10, r.results().size());
    }

    @Test
    void persistentWorkerIsQuarantinedAndStopsReceivingWork() throws Exception {
        AtomicInteger badCalls = new AtomicInteger();
        Body broken = (f, t) -> {
            badCalls.incrementAndGet();
            throw new IllegalStateException("down");
        };
        var c = new Coordinator<>(List.of(worker("bad", broken), worker("good", (f, t) -> f)),
                config(1, 10, GENEROUS, 2));
        JobResult<Integer> r = await(c.submit(30));
        assertEquals(JobResult.Status.COMPLETED, r.status());
        assertTrue(badCalls.get() <= 2, "quarantined worker kept receiving work: " + badCalls.get());
    }

    @Test
    void jobFailsClearlyWhenEveryWorkerIsQuarantined() throws Exception {
        Body broken = (f, t) -> {
            throw new IllegalStateException("down");
        };
        var c = new Coordinator<>(List.of(worker("a", broken), worker("b", broken)),
                config(1, 50, GENEROUS, 1));
        JobResult<Integer> r = await(c.submit(5));
        assertEquals(JobResult.Status.FAILED, r.status());
        assertEquals(5, r.failures().size());
        assertTrue(r.failures().values().stream().anyMatch(m -> m.contains("no healthy workers")
                || m.contains("IllegalStateException")));
    }

    @Test
    void exhaustedAttemptsFailTheFragmentButKeepOtherResults() throws Exception {
        Body body = (f, t) -> {
            if (f == 3) {
                throw new IllegalStateException("poison");
            }
            return f;
        };
        var c = new Coordinator<>(List.of(worker("a", body)), config(2, 3, GENEROUS, 1000));
        JobResult<Integer> r = await(c.submit(8));
        assertEquals(JobResult.Status.FAILED, r.status());
        assertEquals(7, r.results().size());
        assertEquals(1, r.failures().size());
        assertTrue(r.failures().get(3).contains("poison"));
    }

    @Test
    void nonRetryableFailureIsNotRetried() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        Body body = (f, t) -> {
            calls.incrementAndGet();
            throw new NonRetryableException("unsupported type");
        };
        var c = new Coordinator<>(List.of(worker("a", body)), config(1, 5, GENEROUS, 1000));
        JobResult<Integer> r = await(c.submit(1));
        assertEquals(JobResult.Status.FAILED, r.status());
        assertEquals(1, calls.get());
    }

    @Test
    void hungWorkerIsAbandonedAndFragmentRetriedElsewhere() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        Body hang = (f, t) -> {
            never.await(); // honours interruption, like a well-behaved blocking call
            return -1;
        };
        var c = new Coordinator<>(List.of(worker("hung", hang), worker("ok", (f, t) -> f)),
                config(2, 3, Duration.ofMillis(100), 100));
        long start = System.nanoTime();
        JobResult<Integer> r = await(c.submit(4));
        assertEquals(JobResult.Status.COMPLETED, r.status());
        assertTrue(Duration.ofNanos(System.nanoTime() - start).toSeconds() < 10, "timeouts did not bound the job");
    }

    @Test
    void cancelStopsLaunchingInterruptsRunningAndKeepsPartialResults() throws Exception {
        CountDownLatch started = new CountDownLatch(2);
        AtomicInteger interrupted = new AtomicInteger();
        Body body = (f, t) -> {
            if (f < 2) {
                started.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException e) {
                    interrupted.incrementAndGet();
                    throw e;
                }
            }
            return f;
        };
        var c = new Coordinator<>(List.of(worker("a", body)), config(2, 1, Duration.ofSeconds(60), 100));
        JobHandle<Integer> h = c.submit(50);
        assertTrue(started.await(5, TimeUnit.SECONDS));
        h.cancel();
        JobResult<Integer> r = await(h);
        assertEquals(JobResult.Status.CANCELLED, r.status());
        assertTrue(r.results().size() + r.failures().size() < 50, "cancel should leave work undone");
    }

    @Test
    void progressReflectsFinishedWork() throws Exception {
        var c = new Coordinator<>(List.of(worker("a", (f, t) -> f)), config(2, 1, GENEROUS, 1));
        JobHandle<Integer> h = c.submit(5);
        await(h);
        Progress p = h.progress();
        assertEquals(5, p.total());
        assertEquals(5, p.completed());
        assertEquals(0, p.inFlight());
    }

    @Test
    void invalidConfigurationIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new JobConfig(0, 1, GENEROUS, Duration.ZERO, 1));
        assertThrows(IllegalArgumentException.class, () -> new JobConfig(1, 0, GENEROUS, Duration.ZERO, 1));
        assertThrows(IllegalArgumentException.class, () -> new JobConfig(1, 1, Duration.ZERO, Duration.ZERO, 1));
        assertThrows(IllegalArgumentException.class, () -> new Coordinator<Integer>(List.of(), config(1, 1, GENEROUS, 1)));
    }
}
