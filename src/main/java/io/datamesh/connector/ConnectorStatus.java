package io.datamesh.connector;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/** Response of {@code GET /connectors/{name}/status} on the Kafka Connect REST API. */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ConnectorStatus(String name, State connector, List<TaskState> tasks) {

    public ConnectorStatus {
        tasks = tasks == null ? List.of() : List.copyOf(tasks);
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record State(String state, @JsonProperty("worker_id") String workerId, String trace) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record TaskState(int id, String state, @JsonProperty("worker_id") String workerId, String trace) {}

    /** True if the connector or any of its tasks is FAILED. */
    public boolean failed() {
        return (connector != null && "FAILED".equals(connector.state()))
                || tasks.stream().anyMatch(t -> "FAILED".equals(t.state()));
    }

    /** True only if the connector and every task are RUNNING. */
    public boolean running() {
        return connector != null
                && "RUNNING".equals(connector.state())
                && !tasks.isEmpty()
                && tasks.stream().allMatch(t -> "RUNNING".equals(t.state()));
    }
}
