package io.datamesh.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "datamesh")
public record DataMeshProperties(Connect connect, Cdc cdc, Watchdog watchdog, Sink sink) {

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
}
