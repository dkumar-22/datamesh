package io.datamesh.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class PostgresStateStoreTest {

    @Test
    void parsesRowIdIntoDatasetAndKey() {
        PostgresStateStore.Parsed p = PostgresStateStore.parse("pg_crm/public.customers/customer_id=7");
        assertEquals("pg_crm__public__customers", p.datasetId());
        assertEquals("customer_id=7", p.rowKey());
    }

    @Test
    void keyMayContainSlashes() {
        assertEquals("a/b/c", PostgresStateStore.parse("pg/public.t/a/b/c").rowKey());
    }

    @Test
    void rejectsMalformedRowIds() {
        for (String bad : new String[] {"", "pg", "pg/public.t", "pg/public.t/", "/public.t/k", "pg//k", "pg/customers/k"}) {
            assertThrows(IllegalArgumentException.class, () -> PostgresStateStore.parse(bad), "should reject: " + bad);
        }
    }
}
