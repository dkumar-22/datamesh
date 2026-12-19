package io.datamesh.cdc;

import java.util.Optional;

/**
 * Where materialised row state lives.
 *
 * <p>The only write primitive is a <b>conditional write</b>: "store this unless something newer is
 * already there". That single atomic operation is what turns at-least-once delivery into
 * effectively-once results. A JDBC implementation (Milestone 2) is one statement:
 *
 * <pre>
 * INSERT ... ON CONFLICT (row_id) DO UPDATE SET ...
 *   WHERE excluded.position &gt; target.position
 * </pre>
 */
public interface StateStore {

    Optional<RowState> get(String rowId);

    /** Atomically store {@code candidate} iff its position is strictly after the stored one. */
    WriteOutcome putIfNewer(String rowId, RowState candidate);

    int size();
}
