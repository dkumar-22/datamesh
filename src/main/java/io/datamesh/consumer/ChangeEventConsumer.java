package io.datamesh.consumer;

import io.datamesh.cdc.ChangeEvent;
import io.datamesh.cdc.EnvelopeMapper;
import io.datamesh.cdc.IdempotentApplier;
import io.datamesh.cdc.WriteOutcome;
import io.datamesh.config.DataMeshProperties;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.AbstractConsumerSeekAware;
import org.springframework.stereotype.Component;

/**
 * Reference sink: consumes Debezium change topics and applies them idempotently.
 *
 * <p>Delivery contract: Kafka offsets are committed by the listener container only after
 * {@link #onRecord} returns, so a crash causes redelivery, never loss (at-least-once). The conditional
 * write in {@link IdempotentApplier} makes redelivery harmless (effectively-once state).
 *
 * <p>Ordering contract: Debezium keys every record by the row's primary key, so all changes to a row
 * land in one partition, which one consumer thread processes in order.
 */
@Component
public class ChangeEventConsumer extends AbstractConsumerSeekAware {

    private final EnvelopeMapper mapper;
    private final IdempotentApplier applier;
    private final MeterRegistry metrics;
    private final boolean replayOnStart;

    public ChangeEventConsumer(EnvelopeMapper mapper, IdempotentApplier applier, MeterRegistry metrics,
            DataMeshProperties props) {
        this.mapper = mapper;
        this.applier = applier;
        this.metrics = metrics;
        this.replayOnStart = props.cdc().replayOnStart();
    }

    @KafkaListener(topicPattern = "${datamesh.cdc.topic-pattern}", groupId = "${datamesh.cdc.group-id}")
    public void onRecord(ConsumerRecord<Object, Object> record) {
        String sourceId = sourceIdOf(record.topic());

        // Any exception here is handled by the DefaultErrorHandler in DataMeshConfig
        // (retry with backoff for transient errors, DLQ pointer for malformed data).
        Map<String, Object> key = AvroRecords.toMap(record.key());
        Map<String, Object> value = AvroRecords.toMap(record.value());
        Optional<ChangeEvent> event = mapper.map(sourceId, key, value);

        if (event.isEmpty()) {
            count(sourceId, "ignored"); // tombstone, heartbeat or other non-data record
            return;
        }
        ChangeEvent e = event.get();
        WriteOutcome outcome = applier.apply(e);
        count(sourceId, outcome.name().toLowerCase(Locale.ROOT));

        if (!e.snapshot() && e.tsMs() > 0) {
            // Time between Debezium emitting the event and us applying it: a cheap end-to-end lag signal.
            long lagMs = Math.max(0, System.currentTimeMillis() - e.tsMs());
            metrics.timer("datamesh.cdc.lag", "source", sourceId).record(Duration.ofMillis(lagMs));
        }
    }

    /**
     * The demo store is volatile, so on every (re)assignment rewind to the start of each partition and
     * rebuild. Safe because applying is idempotent. A durable store (Milestone 2) removes this.
     */
    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        super.onPartitionsAssigned(assignments, callback);
        if (replayOnStart) {
            callback.seekToBeginning(assignments.keySet());
        }
    }

    /** Topic names are {@code <sourceId>.<schema>.<table>} and source ids never contain dots. */
    static String sourceIdOf(String topic) {
        int dot = topic.indexOf('.');
        if (dot <= 0) {
            throw new IllegalArgumentException("Unexpected topic name: " + topic);
        }
        return topic.substring(0, dot);
    }

    private void count(String sourceId, String result) {
        metrics.counter("datamesh.cdc.events", "source", sourceId, "result", result).increment();
    }
}
