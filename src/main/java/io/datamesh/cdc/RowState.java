package io.datamesh.cdc;

import java.util.Map;
import java.util.Objects;

/**
 * What the sink remembers about one row.
 *
 * <p>Deletes are kept as <b>tombstones</b> ({@code deleted = true}) carrying the delete's position,
 * instead of removing the row. Otherwise a late duplicate of an older update could "resurrect" a
 * row that was already deleted.
 */
public record RowState(Map<String, Object> data, boolean deleted, Position position) {

    public RowState {
        Objects.requireNonNull(position, "position");
        if (deleted && data != null) {
            throw new IllegalArgumentException("A deleted row must not carry data");
        }
        if (!deleted && data == null) {
            throw new IllegalArgumentException("A live row must carry data");
        }
    }
}
