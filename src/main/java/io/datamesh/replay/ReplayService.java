package io.datamesh.replay;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

/**
 * Replay = moving a consumer group's committed offsets backwards, so the group re-reads history.
 * Safe because the sink is idempotent. Kafka only allows this while the group has no active members,
 * so stop the consumer first.
 */
@Service
public class ReplayService {

    public enum Mode { EARLIEST, TIMESTAMP }

    private static final long TIMEOUT_SECONDS = 15;

    private final KafkaAdmin kafkaAdmin;

    public ReplayService(KafkaAdmin kafkaAdmin) {
        this.kafkaAdmin = kafkaAdmin;
    }

    /** @return the new committed offset per partition, for the operator to see what happened */
    public Map<String, Long> rewind(String group, List<String> topics, Mode mode, Long timestampMs) {
        if (mode == Mode.TIMESTAMP && (timestampMs == null || timestampMs < 0)) {
            throw new IllegalArgumentException("timestampMs is required for mode TIMESTAMP");
        }
        if (topics == null || topics.isEmpty()) {
            throw new IllegalArgumentException("at least one topic is required");
        }
        try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
            Map<String, TopicDescription> described =
                    admin.describeTopics(topics).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            for (TopicDescription td : described.values()) {
                td.partitions().forEach(p -> request.put(new TopicPartition(td.name(), p.partition()),
                        mode == Mode.EARLIEST ? OffsetSpec.earliest() : OffsetSpec.forTimestamp(timestampMs)));
            }
            Map<TopicPartition, ListOffsetsResultInfo> found =
                    admin.listOffsets(request).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Map<TopicPartition, OffsetAndMetadata> target = new HashMap<>();
            Map<TopicPartition, OffsetSpec> needLatest = new HashMap<>();
            found.forEach((tp, info) -> {
                if (info.offset() < 0) {
                    needLatest.put(tp, OffsetSpec.latest()); // no record at/after the timestamp: start at the end
                } else {
                    target.put(tp, new OffsetAndMetadata(info.offset()));
                }
            });
            if (!needLatest.isEmpty()) {
                admin.listOffsets(needLatest).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .forEach((tp, info) -> target.put(tp, new OffsetAndMetadata(info.offset())));
            }

            admin.alterConsumerGroupOffsets(group, target).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Map<String, Long> result = new TreeMap<>();
            target.forEach((tp, om) -> result.put(tp.toString(), om.offset()));
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while rewinding offsets", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Could not rewind offsets (is the consumer group still running?): "
                    + e.getMessage(), e);
        }
    }
}
