package io.datamesh.config;

import io.datamesh.cdc.EnvelopeMapper;
import io.datamesh.cdc.IdempotentApplier;
import io.datamesh.cdc.StateStore;
import io.datamesh.consumer.DeadLetterPointerPublisher;
import io.datamesh.consumer.FailureClassifier;
import java.time.Duration;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

/** Beans for the change-event consumer (data plane). */
@Configuration
public class CdcConfig {

    @Bean
    EnvelopeMapper envelopeMapper() {
        return new EnvelopeMapper();
    }

    @Bean
    IdempotentApplier idempotentApplier(StateStore store) {
        return new IdempotentApplier(store);
    }

    @Bean
    NewTopic deadLetterTopic(DataMeshProperties props) {
        // One partition is plenty for diagnostics; keep entries longer than a human is likely to
        // need to react (30 days).
        return TopicBuilder.name(props.cdc().dlqTopic())
                .partitions(1)
                .replicas(props.connect().replicationFactor())
                .config("retention.ms", String.valueOf(Duration.ofDays(30).toMillis()))
                .build();
    }

    /**
     * Failure policy for the change-event consumer, driven by {@link FailureClassifier}.
     *
     * <ul>
     *   <li><b>Infrastructure errors</b> (sink or catalog unreachable, deadlock, ...): retried without
     *       limit, backing off from 1s to 30s. The partition pauses and lag grows (alertable); nothing
     *       is dead-lettered because a dependency was down. Each retry returns to the poll loop, and
     *       30s stays far below {@code max.poll.interval.ms}, so the consumer is not evicted.
     *   <li><b>Data errors</b> (malformed envelope, a row the database rejects): retrying cannot help,
     *       so the record goes straight to the dead-letter topic as a pointer.
     *   <li>If the DLQ publish itself fails the record is NOT skipped: the container re-seeks and
     *       redelivers, so nothing is lost silently.
     * </ul>
     */
    @Bean
    DefaultErrorHandler cdcErrorHandler(DeadLetterPointerPublisher deadLetters) {
        ExponentialBackOff infrastructure = new ExponentialBackOff(1_000, 2.0);
        infrastructure.setMaxInterval(30_000);
        infrastructure.setMaxElapsedTime(Long.MAX_VALUE);
        BackOff data = new FixedBackOff(0L, 0L); // no retries: straight to the recoverer

        DefaultErrorHandler handler = new DefaultErrorHandler(deadLetters::publish, data);
        handler.setBackOffFunction((record, ex) ->
                FailureClassifier.isInfrastructure(ex) ? infrastructure : data);
        return handler;
    }
}
