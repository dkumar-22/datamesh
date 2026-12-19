package io.datamesh.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.datamesh.config.DataMeshProperties;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Records that a change event could not be processed, as a <b>pointer</b> (topic, partition, offset)
 * plus the error, rather than copying the payload.
 *
 * <p>Why pointers: the payload is Avro bound to schemas in the registry and is already durably stored
 * in the source topic, so the DLQ stays small, needs no special serialisation, and replay is "seek to
 * this offset". The trade-off: change topics are log-compacted, so the record at a dead-lettered offset
 * is eventually removed once a newer event for the same key exists. Inspect poison records promptly
 * (alert on any DLQ entry); the DLQ entry itself is kept for 30 days.
 *
 * <p>Publishing is synchronous. If it fails, this method throws, the error handler does NOT skip the
 * record, and the container redelivers it: a failed DLQ write can never cause silent data loss.
 */
@Component
public class DeadLetterPointerPublisher {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterPointerPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final MeterRegistry metrics;
    private final String dlqTopic;
    private final String groupId;

    public DeadLetterPointerPublisher(KafkaTemplate<String, String> kafka, ObjectMapper json, MeterRegistry metrics,
            DataMeshProperties props) {
        this.kafka = kafka;
        this.json = json;
        this.metrics = metrics;
        this.dlqTopic = props.cdc().dlqTopic();
        this.groupId = props.cdc().groupId();
    }

    public void publish(ConsumerRecord<?, ?> record, Exception failure) {
        Throwable root = failure;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("topic", record.topic());
        body.put("partition", record.partition());
        body.put("offset", record.offset());
        body.put("recordTimestamp", record.timestamp());
        body.put("consumerGroup", groupId);
        body.put("errorClass", root.getClass().getName());
        body.put("errorMessage", String.valueOf(root.getMessage()));
        body.put("deadLetteredAt", Instant.now().toString());

        try {
            String key = record.topic() + "-" + record.partition() + "-" + record.offset();
            kafka.send(dlqTopic, key, json.writeValueAsString(body)).get(10, TimeUnit.SECONDS);
        } catch (JsonProcessingException | ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Could not write to the DLQ; the record will be redelivered", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while writing to the DLQ", e);
        }
        metrics.counter("datamesh.cdc.dead_lettered", "topic", record.topic()).increment();
        log.error("Dead-lettered {}-{}@{}: {}", record.topic(), record.partition(), record.offset(), root.toString());
    }
}
