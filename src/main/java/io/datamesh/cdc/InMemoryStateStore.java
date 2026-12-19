package io.datamesh.cdc;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * In-memory reference implementation, used by tests.
 *
 * <p><b>Volatile by design.</b> Its state vanishes on restart, so it must never back a consumer that
 * commits Kafka offsets: that would silently lose data. The application uses the durable
 * {@code PostgresStateStore} instead.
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
