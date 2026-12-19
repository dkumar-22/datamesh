package io.datamesh.connector;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Self-healing for CDC connectors.
 *
 * <p>Kafka Connect does not restart a FAILED task by itself: it stays failed until someone calls the
 * restart API. This watchdog is that someone, bounded by {@link RestartPolicy} so a permanently broken
 * connector is escalated to a human (error log + metric) instead of being restarted forever.
 */
@Component
@ConditionalOnProperty(name = "datamesh.watchdog.enabled", havingValue = "true", matchIfMissing = true)
public class ConnectorWatchdog {

    private static final Logger log = LoggerFactory.getLogger(ConnectorWatchdog.class);

    private final KafkaConnectClient connect;
    private final RestartPolicy policy;
    private final MeterRegistry metrics;

    public ConnectorWatchdog(KafkaConnectClient connect, RestartPolicy policy, MeterRegistry metrics) {
        this.connect = connect;
        this.policy = policy;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelayString = "${datamesh.watchdog.interval-ms}")
    public void check() {
        List<String> names;
        try {
            names = connect.listConnectors();
        } catch (KafkaConnectException e) {
            // Connect itself is down: nothing to restart. The health indicator / alerts cover this.
            log.warn("Watchdog cannot reach Kafka Connect: {}", e.getMessage());
            return;
        }
        Instant now = Instant.now();
        for (String name : names) {
            if (SourceDefinition.idFromConnectorName(name) == null) {
                continue; // not ours
            }
            try {
                connect.status(name).ifPresent(status -> evaluate(name, status, now));
            } catch (RuntimeException e) {
                log.warn("Watchdog could not evaluate {}: {}", name, e.getMessage());
            }
        }
    }

    private void evaluate(String name, ConnectorStatus status, Instant now) {
        if (!status.failed()) {
            policy.recordHealthy(name, now);
            return;
        }
        if (policy.exhausted(name)) {
            metrics.counter("datamesh.connector.restart.exhausted", "connector", name).increment();
            log.error("Connector {} is still FAILED after the maximum number of automatic restarts. "
                    + "Manual intervention required. Trace: {}", name, firstTrace(status));
            return;
        }
        if (policy.shouldRestart(name, now)) {
            log.warn("Connector {} is FAILED, restarting failed tasks. Trace: {}", name, firstTrace(status));
            policy.recordAttempt(name, now);
            connect.restartFailed(name);
            metrics.counter("datamesh.connector.restarts", "connector", name).increment();
        }
    }

    private static String firstTrace(ConnectorStatus status) {
        if (status.connector() != null && status.connector().trace() != null) {
            return abbreviate(status.connector().trace());
        }
        return status.tasks().stream().map(ConnectorStatus.TaskState::trace).filter(t -> t != null)
                .findFirst().map(ConnectorWatchdog::abbreviate).orElse("(none)");
    }

    private static String abbreviate(String trace) {
        int nl = trace.indexOf('\n');
        String first = nl < 0 ? trace : trace.substring(0, nl);
        return first.length() > 300 ? first.substring(0, 300) + "..." : first;
    }
}
