package io.datamesh.connector;

import io.datamesh.config.DataMeshProperties;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;

/**
 * Thin client for the Kafka Connect REST API.
 *
 * <p>Design choice: DataMesh keeps <b>no database of its own</b> for connector state. Kafka Connect
 * already persists connector configs, offsets and statuses in Kafka topics, so this manager stays
 * stateless and cannot drift from the truth (and is not a new single point of failure).
 *
 * <p>All timeouts are explicit: a hung Connect worker must not hang our request threads.
 */
@Component
public class KafkaConnectClient {

    private final RestClient http;

    public KafkaConnectClient(DataMeshProperties props) {
        HttpClient jdk = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(jdk);
        factory.setReadTimeout(Duration.ofSeconds(10));
        this.http = RestClient.builder().baseUrl(props.connect().url()).requestFactory(factory).build();
    }

    public List<String> listConnectors() {
        return call(() -> http.get().uri("/connectors").retrieve().body(new ParameterizedTypeReference<List<String>>() {}));
    }

    public Optional<ConnectorStatus> status(String name) {
        try {
            return Optional.ofNullable(
                    call(() -> http.get().uri("/connectors/{n}/status", name).retrieve().body(ConnectorStatus.class)));
        } catch (KafkaConnectException e) {
            if (e.status() == 404) {
                return Optional.empty();
            }
            throw e;
        }
    }

    /** Create-or-update. PUT .../config is idempotent, so registering the same source twice is safe. */
    public void putConfig(String name, Map<String, String> config) {
        call(() -> http.put().uri("/connectors/{n}/config", name)
                .contentType(MediaType.APPLICATION_JSON).body(config).retrieve().toBodilessEntity());
    }

    /** Restart only what failed (connector instance and failed tasks), leaving healthy tasks alone. */
    public void restartFailed(String name) {
        call(() -> http.post().uri("/connectors/{n}/restart?includeTasks=true&onlyFailed=true", name)
                .retrieve().toBodilessEntity());
    }

    public void pause(String name) {
        call(() -> http.put().uri("/connectors/{n}/pause", name).retrieve().toBodilessEntity());
    }

    public void resume(String name) {
        call(() -> http.put().uri("/connectors/{n}/resume", name).retrieve().toBodilessEntity());
    }

    public void delete(String name) {
        call(() -> http.delete().uri("/connectors/{n}", name).retrieve().toBodilessEntity());
    }

    private static <T> T call(Supplier<T> action) {
        try {
            return action.get();
        } catch (RestClientResponseException e) {
            throw new KafkaConnectException(e.getStatusCode().value(), e.getResponseBodyAsString(), e);
        } catch (RestClientException e) {
            throw new KafkaConnectException(503, "Kafka Connect is unreachable: " + e.getMessage(), e);
        }
    }
}
