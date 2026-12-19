package io.datamesh.connector;

/**
 * Cluster-level facts needed to build connector configs. Addresses here are the ones the
 * <b>Kafka Connect container</b> uses (e.g. {@code kafka:9092}), which differ from the ones a
 * process on the host uses (e.g. {@code localhost:29092}).
 *
 * @param kafkaBootstrapServers bootstrap servers as seen from Connect (used for MySQL schema history)
 * @param registryUrl Apicurio registry API base URL as seen from Connect
 * @param topicPartitions partitions for auto-created change topics (more = more consumer parallelism;
 *     changing it later breaks the per-key ordering guarantee for data already written)
 * @param replicationFactor 1 for the single-broker demo; use 3 with min.insync.replicas=2 in production
 * @param autoCreatePublication let Debezium create the PostgreSQL publication. Needs table-owner
 *     privileges, so the secure default is false: a DBA creates the publication.
 */
public record ConnectSettings(
        String kafkaBootstrapServers,
        String registryUrl,
        int topicPartitions,
        int replicationFactor,
        boolean autoCreatePublication) {

    public ConnectSettings {
        if (kafkaBootstrapServers == null || kafkaBootstrapServers.isBlank()) {
            throw new IllegalArgumentException("kafkaBootstrapServers is required");
        }
        if (registryUrl == null || registryUrl.isBlank()) {
            throw new IllegalArgumentException("registryUrl is required");
        }
        if (topicPartitions < 1) {
            throw new IllegalArgumentException("topicPartitions must be >= 1");
        }
        if (replicationFactor < 1) {
            throw new IllegalArgumentException("replicationFactor must be >= 1");
        }
    }
}
