package io.datamesh.consumer;

import io.datamesh.catalog.DatasetManager;
import io.datamesh.catalog.DatasetRef;
import io.datamesh.cdc.ChangeEvent;
import io.datamesh.cdc.EnvelopeMapper;
import io.datamesh.cdc.IdempotentApplier;
import io.datamesh.cdc.WriteOutcome;
import io.datamesh.config.DataMeshProperties;
import io.datamesh.sync.CheckpointTracker;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.avro.generic.GenericRecord;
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
    private final DatasetManager datasets;
    private final CheckpointTracker checkpoints;
    private final MeterRegistry metrics;
    private final boolean replayOnStart;

    public ChangeEventConsumer(EnvelopeMapper mapper, IdempotentApplier applier, DatasetManager datasets,
            CheckpointTracker checkpoints, MeterRegistry metrics, DataMeshProperties props) {
        this.mapper = mapper;
        this.applier = applier;
        this.datasets = datasets;
        this.checkpoints = checkpoints;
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

        // Register or evolve the dataset BEFORE writing, so its table exists. The schema comes from the
        // envelope (not the row), so even a delete as the first event of a table creates it correctly.
        // Unchanged schemas are a map lookup; only a changed schema reaches the catalog.
        DatasetRef dataset = DatasetRef.of(sourceId, e.table());
        datasets.observe(dataset, AvroSchemas.afterColumns(((GenericRecord) record.value()).getSchema()));

        WriteOutcome outcome = applier.apply(e);
        count(sourceId, outcome.name().toLowerCase(Locale.ROOT));
        checkpoints.record(dataset.datasetId(), e.snapshot(), outcome, e.position());

        if (!e.snapshot() && e.tsMs() > 0) {
            // Time between Debezium emitting the event and us applying it: a cheap end-to-end lag signal.
            long lagMs = Math.max(0, System.currentTimeMillis() - e.tsMs());
            metrics.timer("datamesh.cdc.lag", "source", sourceId).record(Duration.ofMillis(lagMs));
        }
    }

    /**
     * Opt-in rebuild: when {@code datamesh.cdc.replay-on-start} is true, rewind every assigned partition
     * to the beginning so the sink is rebuilt from the compacted topics. Safe because applying is
     * idempotent. Off by default: the PostgreSQL sink resumes from committed offsets.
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
