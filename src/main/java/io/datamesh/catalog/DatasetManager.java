package io.datamesh.catalog;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Keeps the catalog in step with the schemas seen on the wire.
 *
 * <p>{@link #observe} is called for every batch, so the common case (schema unchanged) is a map lookup
 * with no I/O. Only a changed schema reaches the catalog.
 */
public final class DatasetManager {

    private final CatalogRepository repository;
    private final Map<String, List<ColumnDef>> lastSeen = new ConcurrentHashMap<>();

    public DatasetManager(CatalogRepository repository) {
        this.repository = Objects.requireNonNull(repository, "repository");
    }

    public SchemaDecision observe(DatasetRef ref, List<ColumnDef> incoming) {
        if (incoming.equals(lastSeen.get(ref.datasetId()))) {
            return new SchemaDecision(SchemaDecision.Kind.NO_CHANGE, incoming, List.of());
        }
        SchemaVersion current = repository.latestSchema(ref.datasetId()).orElse(null);
        SchemaDecision decision = SchemaTracker.evaluate(current, incoming);

        switch (decision.kind()) {
            case NEW -> repository.registerSchema(ref, new SchemaVersion(1, decision.resulting()));
            case ADDITIVE, WIDENING ->
                repository.registerSchema(ref, new SchemaVersion(current.version() + 1, decision.resulting()));
            case BREAKING -> repository.markDrift(ref, new SchemaVersion(current.version() + 1, incoming),
                    String.join("; ", decision.notes()));
            case NO_CHANGE -> { }
        }
        // Remember it even when BREAKING, so a stream of events with the same drifted schema does not
        // hit the catalog every batch.
        lastSeen.put(ref.datasetId(), List.copyOf(incoming));
        return decision;
    }

    /** Operator approval of a held breaking change: the observed schema becomes the next version. */
    public SchemaVersion acceptDrift(DatasetRef ref) {
        SchemaVersion observed = repository.pendingDrift(ref.datasetId())
                .orElseThrow(() -> new NoSuchElementException("No pending schema change for " + ref.datasetId()));
        repository.registerSchema(ref, observed);
        repository.clearDrift(ref.datasetId());
        lastSeen.remove(ref.datasetId());
        return observed;
    }
}
