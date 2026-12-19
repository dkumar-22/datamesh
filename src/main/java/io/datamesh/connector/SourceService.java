package io.datamesh.connector;

import java.util.List;
import java.util.NoSuchElementException;
import org.springframework.stereotype.Service;

/** Source Connector Manager: registers and operates CDC sources by driving Kafka Connect. */
@Service
public class SourceService {

    private final KafkaConnectClient connect;
    private final DebeziumConfigFactory configFactory;
    private final ConnectSettings settings;

    public SourceService(KafkaConnectClient connect, DebeziumConfigFactory configFactory, ConnectSettings settings) {
        this.connect = connect;
        this.configFactory = configFactory;
        this.settings = settings;
    }

    public SourceView register(SourceDefinition def) {
        connect.putConfig(def.connectorName(), configFactory.build(def, settings));
        return SourceView.of(def.id(), def.connectorName(), connect.status(def.connectorName()).orElse(null));
    }

    public List<SourceView> list() {
        return connect.listConnectors().stream()
                .filter(name -> SourceDefinition.idFromConnectorName(name) != null) // ignore connectors we do not own
                .map(name -> SourceView.of(SourceDefinition.idFromConnectorName(name), name,
                        connect.status(name).orElse(null)))
                .toList();
    }

    public SourceView get(String id) {
        String name = connectorNameFor(id);
        return SourceView.of(id, name, connect.status(name).orElseThrow(() -> notFound(id)));
    }

    public void restart(String id) {
        connect.restartFailed(existing(id));
    }

    public void pause(String id) {
        connect.pause(existing(id));
    }

    public void resume(String id) {
        connect.resume(existing(id));
    }

    /**
     * Removes the connector. This does NOT drop the PostgreSQL replication slot: the slot lives on the
     * database server and keeps retaining WAL until a DBA drops it (a deliberate guard against
     * silently losing the resume point; see docs/02-failure-modes.md).
     */
    public void delete(String id) {
        connect.delete(existing(id));
    }

    private String existing(String id) {
        String name = connectorNameFor(id);
        connect.status(name).orElseThrow(() -> notFound(id));
        return name;
    }

    private static String connectorNameFor(String id) {
        return SourceDefinition.CONNECTOR_PREFIX + id;
    }

    private static NoSuchElementException notFound(String id) {
        return new NoSuchElementException("No source with id '" + id + "'");
    }
}
