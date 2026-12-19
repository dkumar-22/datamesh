package io.datamesh.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "datamesh")
public record DataMeshProperties(Connect connect, Cdc cdc, Watchdog watchdog, Sink sink, Query query) {

    public record Connect(
            String url,
            String internalKafkaBootstrapServers,
            String internalRegistryUrl,
            int topicPartitions,
            int replicationFactor,
            boolean autoCreatePublication) {}

    public record Cdc(String groupId, String topicPattern, String dlqTopic, boolean replayOnStart) {}

    public record Watchdog(
            boolean enabled,
            long intervalMs,
            int maxRestartAttempts,
            long baseBackoffSeconds,
            long maxBackoffSeconds,
            long stableAfterSeconds) {}

    /** @param checkpointFlushMs how often sync progress is persisted to the catalog */
    public record Sink(long checkpointFlushMs) {}

    /**
     * The read-only query API. {@code url}, {@code username} and {@code password} identify the
     * {@code datamesh_reader} role, a different login from the application's own sink user.
     */
    public record Query(String url, String username, String password, int defaultMaxRows, int hardMaxRows,
            int timeoutSeconds, int maxSqlLength) {}
}
