package io.datamesh.config;

import io.datamesh.cdc.EnvelopeMapper;
import io.datamesh.cdc.IdempotentApplier;
import io.datamesh.cdc.InMemoryStateStore;
import io.datamesh.cdc.StateStore;
import io.datamesh.consumer.DeadLetterPointerPublisher;
import java.time.Duration;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/** Beans for the change-event consumer (data plane). */
@Configuration
public class CdcConfig {

    @Bean
    EnvelopeMapper envelopeMapper() {
        return new EnvelopeMapper();
    }

    /** Milestone 1 reference store (volatile). Milestone 2 replaces it with a durable JDBC store. */
    @Bean
    StateStore stateStore() {
        return new InMemoryStateStore();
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
     * Failure policy for the change-event consumer. Spring Boot attaches this to the auto-configured
     * listener container factory.
     *
     * <ul>
     *   <li>Transient failures (e.g. the sink is briefly unavailable): retry with exponential backoff.
     *   <li>Malformed/undecodable data: retrying can never help, so skip straight to the DLQ.
     *   <li>If even the DLQ publish fails, the record is NOT skipped: the container re-seeks and
     *       redelivers, so nothing is lost silently.
     * </ul>
     */
    @Bean
    DefaultErrorHandler cdcErrorHandler(DeadLetterPointerPublisher deadLetters) {
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(5);
        backOff.setInitialInterval(500);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(10_000);
        DefaultErrorHandler handler = new DefaultErrorHandler(deadLetters::publish, backOff);
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        return handler;
    }
}
