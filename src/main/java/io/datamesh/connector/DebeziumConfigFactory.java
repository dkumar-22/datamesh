package io.datamesh.connector;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Builds the Kafka Connect configuration for a Debezium connector from a {@link SourceDefinition}.
 *
 * <p>Every setting below is deliberate; the comments explain the reasoning because each one is a
 * likely interview question.
 */
public final class DebeziumConfigFactory {

    private static final String AVRO_CONVERTER = "io.apicurio.registry.utils.converter.AvroConverter";
    private static final int HEARTBEAT_MS = 10_000;

    public Map<String, String> build(SourceDefinition def, ConnectSettings settings) {
        Map<String, String> c = new LinkedHashMap<>();

        c.put("connector.class", def.type().connectorClass());
        // Debezium source connectors read ONE ordered log, so they are inherently single-task.
        // Scale-out happens downstream (partitioned topics + consumer groups), not here.
        c.put("tasks.max", "1");

        // topic.prefix namespaces every topic: <prefix>.<schema>.<table>
        c.put("topic.prefix", def.id());

        c.put("database.hostname", def.host());
        c.put("database.port", String.valueOf(def.port()));
        c.put("database.user", def.username());
        // Resolved inside Kafka Connect from its environment (EnvVarConfigProvider); never stored in clear.
        c.put("database.password", "${env:" + def.passwordEnvVar() + "}");

        c.put("table.include.list", String.join(",", def.tables()));

        // initial = consistent snapshot of existing rows, then stream the log from the exact snapshot position.
        c.put("snapshot.mode", "initial");

        // After a delete Debezium emits a tombstone (null value) so Kafka log compaction can purge the key.
        c.put("tombstones.on.delete", "true");

        // Emit DECIMAL/NUMERIC as exact decimal strings. The default (precise) is an Avro byte array whose
        // scale lives only in the schema, which would force the sink to decode logical types. A string is
        // lossless, readable in the raw JSONB layer and cast to NUMERIC by the typed view.
        c.put("decimal.handling.mode", "string");

        // Heartbeats let the connector advance and acknowledge its position even when the captured
        // tables are idle (prevents unbounded WAL growth on PostgreSQL).
        c.put("heartbeat.interval.ms", String.valueOf(HEARTBEAT_MS));

        // Avro + schema registry, Confluent wire format (magic byte + 4-byte id) so any standard
        // deserializer can read it. Property spellings follow the Debezium Avro documentation.
        for (String side : new String[] {"key", "value"}) {
            c.put(side + ".converter", AVRO_CONVERTER);
            c.put(side + ".converter.apicurio.registry.url", settings.registryUrl());
            c.put(side + ".converter.apicurio.registry.auto-register", "true");
            c.put(side + ".converter.apicurio.registry.find-latest", "true");
            c.put(side + ".converter.apicurio.registry.as-confluent", "true");
            c.put(side + ".converter.apicurio.use-id", "contentId");
            c.put(side + ".converter.apicurio.registry.headers.enabled", "false");
        }
        c.put("schema.name.adjustment.mode", "avro");

        // Topic auto-creation via Connect.
        // These topics carry the CURRENT STATE of each row, keyed by primary key. Log compaction keeps at
        // least the latest event per key forever and discards superseded ones, so a consumer can always
        // rebuild the whole table by reading from the start. Time-based "delete" retention would instead
        // silently drop any row that has not changed within the retention window.
        // Trade-off: intermediate history is not kept (this is state replication, not an audit log), and a
        // consumer must read a delete's tombstone within delete.retention.ms (default 24h) to see the delete.
        c.put("topic.creation.default.replication.factor", String.valueOf(settings.replicationFactor()));
        c.put("topic.creation.default.partitions", String.valueOf(settings.topicPartitions()));
        c.put("topic.creation.default.cleanup.policy", "compact");

        switch (def.type()) {
            case POSTGRES -> addPostgres(c, def, settings);
            case MYSQL -> addMysql(c, def, settings);
        }
        return c;
    }

    private void addPostgres(Map<String, String> c, SourceDefinition def, ConnectSettings settings) {
        // pgoutput ships with PostgreSQL 10+, so nothing to install on the database server.
        c.put("plugin.name", "pgoutput");
        c.put("database.dbname", def.database());
        // A replication slot is the server-side bookmark: Postgres keeps WAL until the slot's
        // consumer confirms it. One slot per source, named predictably so operators can monitor it.
        c.put("slot.name", "dm_" + def.id());
        c.put("publication.name", "dm_pub_" + def.id());
        // 'disabled' = a DBA pre-creates the publication (least privilege). 'filtered' = Debezium creates
        // it for only the listed tables, which requires the connector user to own those tables.
        c.put("publication.autocreate.mode", settings.autoCreatePublication() ? "filtered" : "disabled");
    }

    private void addMysql(Map<String, String> c, SourceDefinition def, ConnectSettings settings) {
        // Must be unique among every client (and replica) connected to this MySQL server.
        c.put("database.server.id", String.valueOf(mysqlServerId(def.id())));
        c.put("database.include.list", def.database());
        // The binlog does not carry full DDL history, so Debezium keeps its own schema history topic
        // to interpret old binlog events with the schema that was valid at the time.
        c.put("schema.history.internal.kafka.bootstrap.servers", settings.kafkaBootstrapServers());
        c.put("schema.history.internal.kafka.topic", "schemahistory." + def.id());
        c.put("include.schema.changes", "true");
        // 'minimal' holds a global read lock only briefly while it reads the binlog position and schema.
        c.put("snapshot.locking.mode", "minimal");
    }

    /** Deterministic server id derived from the source id so a re-registration keeps the same id. */
    static long mysqlServerId(String sourceId) {
        return 5400L + Math.floorMod(sourceId.hashCode(), 1_000_000);
    }
}
