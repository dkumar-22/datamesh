package io.datamesh.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class EnvelopeMapperTest {

    private final EnvelopeMapper mapper = new EnvelopeMapper();

    private static Map<String, Object> pgSource(long lsn, String snapshot) {
        Map<String, Object> s = new HashMap<>();
        s.put("connector", "postgresql");
        s.put("schema", "public");
        s.put("table", "customers");
        s.put("lsn", lsn);
        s.put("snapshot", snapshot);
        return s;
    }

    private static Map<String, Object> envelope(String op, Map<String, Object> before, Map<String, Object> after,
            Map<String, Object> source) {
        Map<String, Object> v = new HashMap<>();
        v.put("op", op);
        v.put("before", before);
        v.put("after", after);
        v.put("source", source);
        v.put("ts_ms", 1_700_000_000_000L);
        return v;
    }

    @Test
    void mapsAPostgresUpdate() {
        ChangeEvent e = mapper.map("pg_crm", Map.of("customer_id", 7),
                envelope("u", Map.of("customer_id", 7, "customer_name", "Asha"),
                        Map.of("customer_id", 7, "customer_name", "Asha Rao"), pgSource(555, "false")))
                .orElseThrow();
        assertEquals("pg_crm", e.sourceId());
        assertEquals("public.customers", e.table());
        assertEquals("customer_id=7", e.key());
        assertEquals(Op.UPDATE, e.op());
        assertEquals(Position.postgres(555), e.position());
        assertFalse(e.snapshot());
        assertEquals("Asha Rao", e.after().get("customer_name"));
        assertEquals("pg_crm/public.customers/customer_id=7", e.rowId());
    }

    @Test
    void mapsAMysqlInsertUsingBinlogCoordinates() {
        Map<String, Object> src = new HashMap<>();
        src.put("connector", "mysql");
        src.put("db", "shop");
        src.put("table", "orders");
        src.put("file", "mysql-bin.000012");
        src.put("pos", 4096);
        src.put("row", 1);
        src.put("snapshot", "false");
        ChangeEvent e = mapper.map("mysql_shop", Map.of("order_id", 9L),
                envelope("c", null, Map.of("order_id", 9L, "amount", "10.50"), src)).orElseThrow();
        assertEquals("shop.orders", e.table());
        assertEquals(Position.mysql("mysql-bin.000012", 4096, 1), e.position());
    }

    @Test
    void snapshotReadsAreFlaggedAsSnapshot() {
        ChangeEvent e = mapper.map("pg_crm", Map.of("customer_id", 1),
                envelope("r", null, Map.of("customer_id", 1), pgSource(100, "true"))).orElseThrow();
        assertEquals(Op.SNAPSHOT_READ, e.op());
        assertTrue(e.snapshot());
    }

    @Test
    void deleteHasBeforeImageAndNoAfter() {
        ChangeEvent e = mapper.map("pg_crm", Map.of("customer_id", 1),
                envelope("d", Map.of("customer_id", 1), null, pgSource(200, "false"))).orElseThrow();
        assertEquals(Op.DELETE, e.op());
        assertEquals(null, e.after());
    }

    @Test
    void tombstoneAndNonDataRecordsAreIgnored() {
        assertTrue(mapper.map("pg_crm", Map.of("customer_id", 1), null).isEmpty()); // tombstone
        Map<String, Object> heartbeat = new HashMap<>();
        heartbeat.put("ts_ms", 1L);
        assertTrue(mapper.map("pg_crm", Map.of("ts_ms", 1), heartbeat).isEmpty());
    }

    @Test
    void compositeKeysAreCanonicalisedByFieldName() {
        Map<String, Object> k1 = new LinkedHashMap<>();
        k1.put("b", 2);
        k1.put("a", 1);
        Map<String, Object> k2 = new LinkedHashMap<>();
        k2.put("a", 1);
        k2.put("b", 2);
        assertEquals("a=1,b=2", EnvelopeMapper.canonicalKey(k1));
        assertEquals(EnvelopeMapper.canonicalKey(k1), EnvelopeMapper.canonicalKey(k2));
    }

    @Test
    void truncateIsRejectedLoudlyRatherThanIgnored() {
        assertThrows(IllegalArgumentException.class, () -> mapper.map("pg_crm", Map.of("customer_id", 1),
                envelope("t", null, null, pgSource(1, "false"))));
    }

    @Test
    void missingKeyIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> mapper.map("pg_crm", null,
                envelope("c", null, Map.of("x", 1), pgSource(1, "false"))));
    }

    @Test
    void unsupportedConnectorIsRejected() {
        Map<String, Object> src = new HashMap<>();
        src.put("connector", "oracle");
        assertThrows(IllegalArgumentException.class, () -> mapper.map("x", Map.of("id", 1),
                envelope("c", null, Map.of("id", 1), src)));
    }
}
