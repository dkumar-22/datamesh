package io.datamesh.catalog;

import java.util.Optional;

/**
 * Persistence port for the metadata catalog. Implementations must make each method atomic: in
 * particular {@link #registerSchema} creates the dataset, stores the schema version and rebuilds the
 * typed view in a single transaction, so readers never see a half-applied change.
 */
public interface CatalogRepository {

    Optional<SchemaVersion> latestSchema(String datasetId);

    /** Creates the dataset (and its storage) if absent, stores the version, and rebuilds the typed view. */
    void registerSchema(DatasetRef ref, SchemaVersion version);

    /** Records an unapplied breaking change and flags the dataset {@code SCHEMA_DRIFT}. */
    void markDrift(DatasetRef ref, SchemaVersion observed, String reason);

    Optional<SchemaVersion> pendingDrift(String datasetId);

    /** Clears the drift flag and returns the dataset to {@code ACTIVE}. */
    void clearDrift(String datasetId);
}
