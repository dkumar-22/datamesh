package io.datamesh.config;

import io.datamesh.connector.ConnectSettings;
import io.datamesh.connector.DebeziumConfigFactory;
import io.datamesh.connector.RestartPolicy;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Beans for the Source Connector Manager (control plane). */
@Configuration
public class ControlPlaneConfig {

    @Bean
    DebeziumConfigFactory debeziumConfigFactory() {
        return new DebeziumConfigFactory();
    }

    @Bean
    ConnectSettings connectSettings(DataMeshProperties props) {
        DataMeshProperties.Connect c = props.connect();
        return new ConnectSettings(c.internalKafkaBootstrapServers(), c.internalRegistryUrl(),
                c.topicPartitions(), c.replicationFactor(), c.autoCreatePublication());
    }

    @Bean
    RestartPolicy restartPolicy(DataMeshProperties props) {
        DataMeshProperties.Watchdog w = props.watchdog();
        return new RestartPolicy(w.maxRestartAttempts(), Duration.ofSeconds(w.baseBackoffSeconds()),
                Duration.ofSeconds(w.maxBackoffSeconds()), Duration.ofSeconds(w.stableAfterSeconds()));
    }
}
