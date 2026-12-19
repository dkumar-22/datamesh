package io.datamesh.cdc;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Reference implementation used by tests and the Milestone 1 demo consumer.
 *
 * <p><b>Volatile by design.</b> Because its state vanishes on restart, the demo consumer replays the
 * topics from the beginning on startup (see {@code ChangeEventConsumer}). Committing Kafka offsets
 * while keeping state only in memory would silently lose data; Milestone 2 replaces this class with
 * a durable store so offset and state can be reasoned about together.
 */
public final class InMemoryStateStore implements StateStore {

    private final ConcurrentHashMap<String, RowState> rows = new ConcurrentHashMap<>();

    @Override
    public Optional<RowState> get(String rowId) {
        return Optional.ofNullable(rows.get(rowId));
    }

    @Override
    public WriteOutcome putIfNewer(String rowId, RowState candidate) {
        AtomicReference<WriteOutcome> outcome = new AtomicReference<>();
        // compute() is atomic per key, mirroring the single-statement conditional upsert in a database.
        rows.compute(rowId, (id, current) -> {
            if (current == null) {
                outcome.set(WriteOutcome.APPLIED);
                return candidate;
            }
            int cmp = candidate.position().compareTo(current.position());
            if (cmp > 0) {
                outcome.set(WriteOutcome.APPLIED);
                return candidate;
            }
            outcome.set(cmp == 0 ? WriteOutcome.DUPLICATE : WriteOutcome.STALE);
            return current;
        });
        return outcome.get();
    }

    @Override
    public int size() {
        return rows.size();
    }
}
