package io.datamesh.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

class SourceDefinitionTest {

    private static SourceDefinition pg(String id, String passwordEnvVar, List<String> tables) {
        return new SourceDefinition(id, SourceType.POSTGRES, "postgres", 5432, "crm", "debezium", passwordEnvVar, tables);
    }

    @Test
    void validDefinitionDerivesConnectorName() {
        SourceDefinition d = pg("pg_crm", "DM_PG_PASSWORD", List.of("public.customers"));
        assertEquals("dm-pg_crm", d.connectorName());
        assertEquals("pg_crm", SourceDefinition.idFromConnectorName("dm-pg_crm"));
        assertNull(SourceDefinition.idFromConnectorName("someone-elses-connector"));
    }

    @Test
    void idMustBeSafeForTopicsAndReplicationSlots() {
        for (String bad : new String[] {"PgCrm", "pg-crm", "1pg", "p", "pg.crm", "pg crm", null}) {
            assertThrows(IllegalArgumentException.class,
                    () -> pg(bad, "DM_PG_PASSWORD", List.of("public.customers")), "id: " + bad);
        }
    }

    @Test
    void passwordFieldMustBeAnEnvVarNameNotALiteralPassword() {
        // lower-case or symbol-bearing strings look like real passwords and are refused
        for (String bad : new String[] {"s3cret!", "hunter2", "my password", "", null}) {
            assertThrows(IllegalArgumentException.class,
                    () -> pg("pg_crm", bad, List.of("public.customers")), "passwordEnvVar: " + bad);
        }
    }

    @Test
    void tablesMustBeQualified() {
        assertThrows(IllegalArgumentException.class, () -> pg("pg_crm", "DM_PG_PASSWORD", List.of("customers")));
        assertThrows(IllegalArgumentException.class, () -> pg("pg_crm", "DM_PG_PASSWORD", List.of()));
        assertThrows(IllegalArgumentException.class, () -> pg("pg_crm", "DM_PG_PASSWORD", List.of("public.cust; DROP")));
    }

    @Test
    void mysqlTablesMustBelongToTheConfiguredDatabase() {
        assertThrows(IllegalArgumentException.class, () -> new SourceDefinition("mysql_shop", SourceType.MYSQL,
                "mysql", 3306, "shop", "debezium", "DM_MYSQL_PASSWORD", List.of("other.orders")));
    }

    @Test
    void portIsRangeChecked() {
        assertThrows(IllegalArgumentException.class, () -> new SourceDefinition("pg_crm", SourceType.POSTGRES,
                "postgres", 70000, "crm", "debezium", "DM_PG_PASSWORD", List.of("public.customers")));
    }
}
