package io.datamesh.distrib;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Splits a job into numbered fragments and runs them across workers with bounded concurrency.
 *
 * <p>Guarantees, each covered by a test:
 *
 * <ul>
 *   <li><b>Backpressure</b>: never more than {@code maxInFlight} fragments run at once; the dispatcher
 *       blocks on a semaphore instead of queueing unboundedly.
 *   <li><b>Failure recovery</b>: a failed or timed-out attempt is retried with exponential backoff,
 *       preferring a worker that has not yet failed that fragment.
 *   <li><b>Worker quarantine</b>: a worker with {@code workerFailureThreshold} consecutive failures is
 *       excluded for the rest of the job; if none remain, unfinished fragments fail with a clear reason.
 *   <li><b>Hung workers</b>: each attempt has a wall-clock timeout; the attempt is cancelled, interrupted
 *       and abandoned.
 *   <li><b>Cancellation</b>: stops launching, cancels and interrupts running attempts, keeps partial
 *       results.
 *   <li><b>Fail fast on bad input</b>: {@link NonRetryableException} is not retried.
 * </ul>
 *
 * <p>Fragments are expected to be idempotent: a timed-out attempt may still be running briefly when its
 * retry starts.
 */
public final class Coordinator<R> {

    private final List<Worker<R>> workers;
    private final JobConfig config;

    public Coordinator(List<Worker<R>> workers, JobConfig config) {
        if (workers == null || workers.isEmpty()) {
            throw new IllegalArgumentException("At least one worker is required");
        }
        this.workers = List.copyOf(workers);
        this.config = Objects.requireNonNull(config, "config");
    }

    public JobHandle<R> submit(int fragments) {
        if (fragments < 0) {
            throw new IllegalArgumentException("fragments must be >= 0");
        }
        Job job = new Job(fragments);
        job.start();
        return job;
    }

    private record Pending(int fragment, int attempt, long notBeforeNanos) {}

    private final class Job implements JobHandle<R> {

        private final int total;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition changed = lock.newCondition();
        private final Deque<Pending> queue = new ArrayDeque<>();
        private final Map<Integer, R> results = new HashMap<>();
        private final Map<Integer, String> failures = new HashMap<>();
        private final Map<Integer, Set<String>> failedOn = new HashMap<>();
        private final Map<String, Integer> consecutiveFailures = new HashMap<>();
        private final Set<String> quarantined = new HashSet<>();
        private final Set<CancelToken> running = new HashSet<>();
        private final Semaphore slots = new Semaphore(config.maxInFlight());
        private final CompletableFuture<JobResult<R>> done = new CompletableFuture<>();
        private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        private int inFlight;
        private int roundRobin;
        private volatile boolean cancelled;

        Job(int total) {
            this.total = total;
            long now = System.nanoTime(); // nanoTime may be negative, so "ready now" is a real timestamp, not 0
            for (int i = 0; i < total; i++) {
                queue.add(new Pending(i, 1, now));
            }
        }

        void start() {
            done.whenComplete((r, e) -> executor.shutdownNow());
            Thread.ofPlatform().name("datamesh-coordinator").daemon(true).start(this::dispatch);
        }

        @Override
        public CompletableFuture<JobResult<R>> result() {
            return done;
        }

        @Override
        public Progress progress() {
            lock.lock();
            try {
                return new Progress(total, results.size(), failures.size(), inFlight, queue.size());
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void cancel() {
            cancelled = true;
            lock.lock();
            try {
                running.forEach(CancelToken::cancel);
                changed.signalAll();
            } finally {
                lock.unlock();
            }
        }

        private void dispatch() {
            try {
                while (true) {
                    Pending next = awaitNext();
                    if (next == null) {
                        break;
                    }
                    // Backpressure: wait while maxInFlight attempts are running, but wake regularly so a
                    // cancel is noticed even when every slot is held by a slow attempt.
                    boolean acquired = false;
                    while (!acquired && !cancelled) {
                        acquired = slots.tryAcquire(50, TimeUnit.MILLISECONDS);
                    }
                    if (!acquired) {
                        break;
                    }
                    launch(next);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                finish();
            }
        }

        /** Blocks until a fragment is ready to run. Returns null when the job is over (done, failed, cancelled). */
        private Pending awaitNext() throws InterruptedException {
            lock.lock();
            try {
                while (true) {
                    if (cancelled || terminalCount() == total) {
                        return null;
                    }
                    if (queue.isEmpty()) {
                        changed.await();
                        continue;
                    }
                    if (healthyWorkers().isEmpty()) {
                        for (Pending p : queue) {
                            failures.put(p.fragment(), "no healthy workers remain");
                        }
                        queue.clear();
                        continue;
                    }
                    long now = System.nanoTime();
                    Pending ready = null;
                    long soonest = Long.MAX_VALUE;
                    for (Pending p : queue) {
                        if (p.notBeforeNanos() - now <= 0) {
                            ready = p;
                            break;
                        }
                        soonest = Math.min(soonest, p.notBeforeNanos() - now);
                    }
                    if (ready != null) {
                        queue.remove(ready);
                        return ready;
                    }
                    changed.awaitNanos(soonest);
                }
            } finally {
                lock.unlock();
            }
        }

        private int terminalCount() {
            return results.size() + failures.size();
        }

        private List<Worker<R>> healthyWorkers() {
            List<Worker<R>> out = new ArrayList<>();
            for (Worker<R> w : workers) {
                if (!quarantined.contains(w.name())) {
                    out.add(w);
                }
            }
            return out;
        }

        private Worker<R> pickWorker(int fragment) {
            lock.lock();
            try {
                List<Worker<R>> healthy = healthyWorkers();
                Set<String> avoid = failedOn.getOrDefault(fragment, Set.of());
                List<Worker<R>> preferred = healthy.stream().filter(w -> !avoid.contains(w.name())).toList();
                List<Worker<R>> pool = preferred.isEmpty() ? healthy : preferred;
                if (pool.isEmpty()) {
                    pool = workers; // every worker was quarantined since the check; try one rather than fail on a race
                }
                return pool.get(Math.floorMod(roundRobin++, pool.size()));
            } finally {
                lock.unlock();
            }
        }

        private void launch(Pending p) {
            Worker<R> worker = pickWorker(p.fragment());
            CancelToken token = new CancelToken();
            lock.lock();
            try {
                inFlight++;
                running.add(token);
                if (cancelled) {
                    token.cancel();
                }
            } finally {
                lock.unlock();
            }
            executor.submit(() -> runAttempt(p, worker, token));
        }

        private void runAttempt(Pending p, Worker<R> worker, CancelToken token) {
            R value = null;
            Throwable failure = null;
            Future<R> attempt = null;
            try {
                // The attempt runs on a second virtual thread so this one can enforce the timeout.
                attempt = executor.submit(() -> worker.execute(p.fragment(), token));
                value = attempt.get(config.fragmentTimeout().toNanos(), TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                token.cancel();
                attempt.cancel(true);
                failure = new TimeoutException("fragment " + p.fragment() + " timed out on " + worker.name());
            } catch (ExecutionException e) {
                failure = e.getCause() != null ? e.getCause() : e;
            } catch (InterruptedException e) {
                token.cancel();
                if (attempt != null) {
                    attempt.cancel(true);
                }
                failure = new java.util.concurrent.CancellationException("interrupted");
            }
            complete(p, worker, token, value, failure);
        }

        private void complete(Pending p, Worker<R> worker, CancelToken token, R value, Throwable failure) {
            lock.lock();
            try {
                inFlight--;
                running.remove(token);
                if (failure == null) {
                    results.put(p.fragment(), value);
                    consecutiveFailures.put(worker.name(), 0);
                } else if (cancelled || failure instanceof java.util.concurrent.CancellationException) {
                    failures.put(p.fragment(), "cancelled");
                } else {
                    recordFailure(p, worker, failure);
                }
                changed.signalAll();
            } finally {
                lock.unlock();
                slots.release();
            }
        }

        private void recordFailure(Pending p, Worker<R> worker, Throwable failure) {
            String reason = failure.getClass().getSimpleName() + ": " + failure.getMessage();
            failedOn.computeIfAbsent(p.fragment(), k -> new HashSet<>()).add(worker.name());
            int streak = consecutiveFailures.merge(worker.name(), 1, Integer::sum);
            if (streak >= config.workerFailureThreshold()) {
                quarantined.add(worker.name());
            }
            if (failure instanceof NonRetryableException || p.attempt() >= config.maxAttempts()) {
                failures.put(p.fragment(), reason);
                return;
            }
            long delay = backoffNanos(p.attempt());
            queue.add(new Pending(p.fragment(), p.attempt() + 1, System.nanoTime() + delay));
        }

        private long backoffNanos(int attempt) {
            Duration base = config.retryBackoff();
            return base.toNanos() * (1L << Math.min(attempt - 1, 20));
        }

        private void finish() {
            lock.lock();
            try {
                running.forEach(CancelToken::cancel);
                JobResult.Status status = cancelled ? JobResult.Status.CANCELLED
                        : failures.isEmpty() && results.size() == total ? JobResult.Status.COMPLETED
                        : JobResult.Status.FAILED;
                done.complete(new JobResult<>(status, results, failures));
            } finally {
                lock.unlock();
            }
        }
    }
}
