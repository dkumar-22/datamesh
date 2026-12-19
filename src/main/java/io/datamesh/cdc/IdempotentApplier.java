package io.datamesh.cdc;

import java.util.Objects;

/**
 * Applies change events to a {@link StateStore} so that the final state is the same no matter how
 * many times, or in what duplicated order within a partition's redelivery, events arrive.
 *
 * <p>Correctness argument: for one row, the result is "the event with the highest log position seen
 * so far". That is a max over a totally ordered set, which is idempotent (applying the same event
 * twice changes nothing), commutative and associative. Redelivery, replay and reordering therefore
 * cannot change the outcome.
 */
public final class IdempotentApplier {

    private final StateStore store;

    public IdempotentApplier(StateStore store) {
        this.store = Objects.requireNonNull(store, "store");
    }

    public WriteOutcome apply(ChangeEvent event) {
        RowState candidate;
        if (event.op() == Op.DELETE) {
            candidate = new RowState(null, true, event.position());
        } else {
            if (event.after() == null) {
                throw new IllegalArgumentException(
                        "Event " + event.rowId() + " (" + event.op() + ") has no 'after' image");
            }
            candidate = new RowState(event.after(), false, event.position());
        }
        return store.putIfNewer(event.rowId(), candidate);
    }
}
