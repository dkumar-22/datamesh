package io.datamesh.catalog;

/** Identifies a captured table and the dataset derived from it. */
public record DatasetRef(String datasetId, String sourceId, String table) {

    public DatasetRef {
        Identifiers.requireDatasetId(datasetId);
    }

    public static DatasetRef of(String sourceId, String qualifiedTable) {
        return new DatasetRef(DatasetNaming.datasetId(sourceId, qualifiedTable), sourceId, qualifiedTable);
    }
}
