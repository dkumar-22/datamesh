package io.datamesh.connector;

import java.util.List;

/** What the API returns about a source. Never contains credentials or the raw connector config. */
public record SourceView(String id, String connector, String state, List<String> taskStates, boolean healthy) {

    public static SourceView of(String id, String connectorName, ConnectorStatus status) {
        if (status == null || status.connector() == null) {
            // Connect accepted the config but has not scheduled the connector yet.
            return new SourceView(id, connectorName, "PENDING", List.of(), false);
        }
        return new SourceView(id, connectorName, status.connector().state(),
                status.tasks().stream().map(ConnectorStatus.TaskState::state).toList(), status.running());
    }
}
