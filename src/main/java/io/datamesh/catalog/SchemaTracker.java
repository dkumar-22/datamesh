package io.datamesh.catalog;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Classifies schema changes. The policy is the one most data platforms converge on:
 *
 * <ul>
 *   <li><b>Additive</b> and <b>widening</b> changes are safe for existing readers, so apply them.
 *   <li><b>Removals and incompatible type changes</b> can break readers, so hold them for a human.
 *       Data keeps flowing into the raw JSONB layer meanwhile; only the typed view stays on the old
 *       schema. Nothing is dropped and nothing is guessed.
 * </ul>
 */
public final class SchemaTracker {

    private SchemaTracker() {}

    /** @param current the registered schema, or null if this dataset has never been seen */
    public static SchemaDecision evaluate(SchemaVersion current, List<ColumnDef> incoming) {
        if (current == null) {
            return new SchemaDecision(SchemaDecision.Kind.NEW, incoming, List.of("first schema for dataset"));
        }

        Map<String, ColumnDef> incomingByName = new LinkedHashMap<>();
        incoming.forEach(c -> incomingByName.put(c.name(), c));

        List<String> breaking = new ArrayList<>();
        List<String> widening = new ArrayList<>();
        List<String> additive = new ArrayList<>();
        List<ColumnDef> merged = new ArrayList<>();

        for (ColumnDef existing : current.columns()) {
            ColumnDef now = incomingByName.get(existing.name());
            if (now == null) {
                breaking.add("column '" + existing.name() + "' was removed");
                merged.add(existing);
            } else if (now.type() == existing.type()) {
                merged.add(existing);
            } else if (SqlType.canWiden(existing.type(), now.type())) {
                widening.add("column '" + existing.name() + "' widened " + existing.type() + " -> " + now.type());
                merged.add(new ColumnDef(existing.name(), now.type(), existing.nullable()));
            } else {
                breaking.add("column '" + existing.name() + "' changed " + existing.type() + " -> " + now.type());
                merged.add(existing);
            }
        }
        for (ColumnDef c : incoming) {
            boolean known = current.columns().stream().anyMatch(e -> e.name().equals(c.name()));
            if (!known) {
                additive.add("column '" + c.name() + "' added");
                merged.add(new ColumnDef(c.name(), c.type(), true)); // older rows have no value, so nullable
            }
        }

        if (!breaking.isEmpty()) {
            List<String> notes = new ArrayList<>(breaking);
            return new SchemaDecision(SchemaDecision.Kind.BREAKING, current.columns(), notes);
        }
        if (!widening.isEmpty()) {
            List<String> notes = new ArrayList<>(widening);
            notes.addAll(additive);
            return new SchemaDecision(SchemaDecision.Kind.WIDENING, merged, notes);
        }
        if (!additive.isEmpty()) {
            return new SchemaDecision(SchemaDecision.Kind.ADDITIVE, merged, additive);
        }
        return new SchemaDecision(SchemaDecision.Kind.NO_CHANGE, current.columns(), List.of());
    }
}
