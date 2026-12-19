package io.datamesh.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DebeziumConfigFactoryTest {

    private final DebeziumConfigFactory factory = new DebeziumConfigFactory();
    private final ConnectSettings settings =
            new ConnectSettings("kafka:9092", "http://apicurio:8080/apis/registry/v2", 3, 1, false);

    private final SourceDefinition pg = new SourceDefinition("pg_crm", SourceType.POSTGRES, "postgres", 5432,
            "crm", "debezium", "DM_PG_PASSWORD", List.of("public.customers"));
    private final SourceDefinition mysql = new SourceDefinition("mysql_shop", SourceType.MYSQL, "mysql", 3306,
            "shop", "debezium", "DM_MYSQL_PASSWORD", List.of("shop.orders", "shop.order_items"));

    @Test
    void postgresConfigUsesPgoutputSlotAndPublication() {
        Map<String, String> c = factory.build(pg, settings);
        assertEquals("io.debezium.connector.postgresql.PostgresConnector", c.get("connector.class"));
        assertEquals("pgoutput", c.get("plugin.name"));
        assertEquals("dm_pg_crm", c.get("slot.name"));
        assertEquals("dm_pub_pg_crm", c.get("publication.name"));
        assertEquals("crm", c.get("database.dbname"));
        assertEquals("pg_crm", c.get("topic.prefix"));
        assertEquals("public.customers", c.get("table.include.list"));
        assertEquals("1", c.get("tasks.max"));
    }

    @Test
    void publicationIsNotAutoCreatedByDefaultForLeastPrivilege() {
        assertEquals("disabled", factory.build(pg, settings).get("publication.autocreate.mode"));
        ConnectSettings permissive = new ConnectSettings("kafka:9092", "http://r", 3, 1, true);
        assertEquals("filtered", factory.build(pg, permissive).get("publication.autocreate.mode"));
    }

    @Test
    void passwordIsAReferenceResolvedInsideConnectNeverALiteral() {
        Map<String, String> c = factory.build(pg, settings);
        assertEquals("${env:DM_PG_PASSWORD}", c.get("database.password"));
        c.forEach((k, v) -> assertFalse(v.toLowerCase().contains("password123"), k));
    }

    @Test
    void mysqlConfigHasSchemaHistoryAndStableServerId() {
        Map<String, String> c = factory.build(mysql, settings);
        assertEquals("io.debezium.connector.mysql.MySqlConnector", c.get("connector.class"));
        assertEquals("kafka:9092", c.get("schema.history.internal.kafka.bootstrap.servers"));
        assertEquals("schemahistory.mysql_shop", c.get("schema.history.internal.kafka.topic"));
        assertEquals("shop", c.get("database.include.list"));
        assertEquals("shop.orders,shop.order_items", c.get("table.include.list"));
        assertEquals(c.get("database.server.id"), factory.build(mysql, settings).get("database.server.id"));
        assertNull(c.get("slot.name"));
    }

    @Test
    void bothConnectorsUseAvroWithTheRegistryInConfluentWireFormat() {
        for (SourceDefinition def : List.of(pg, mysql)) {
            Map<String, String> c = factory.build(def, settings);
            for (String side : List.of("key", "value")) {
                assertEquals("io.apicurio.registry.utils.converter.AvroConverter", c.get(side + ".converter"));
                assertEquals("http://apicurio:8080/apis/registry/v2", c.get(side + ".converter.apicurio.registry.url"));
                assertEquals("true", c.get(side + ".converter.apicurio.registry.as-confluent"));
                assertEquals("contentId", c.get(side + ".converter.apicurio.use-id"));
                assertEquals("false", c.get(side + ".converter.apicurio.registry.headers.enabled"));
            }
        }
    }

    @Test
    void decimalsAreEmittedAsExactStrings() {
        assertEquals("string", factory.build(pg, settings).get("decimal.handling.mode"));
    }

    @Test
    void deleteTombstonesAndHeartbeatsAreEnabled() {
        Map<String, String> c = factory.build(pg, settings);
        assertEquals("true", c.get("tombstones.on.delete"));
        assertTrue(Integer.parseInt(c.get("heartbeat.interval.ms")) > 0);
        assertEquals("initial", c.get("snapshot.mode"));
    }

    @Test
    void topicCreationFollowsSettings() {
        Map<String, String> c = factory.build(pg, settings);
        assertEquals("3", c.get("topic.creation.default.partitions"));
        assertEquals("1", c.get("topic.creation.default.replication.factor"));
        // State topics are compacted so the full table can always be rebuilt from the start of the topic.
        assertEquals("compact", c.get("topic.creation.default.cleanup.policy"));
        assertNull(c.get("topic.creation.default.retention.ms"));
    }
}
