package io.datamesh.reconcile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.datamesh.catalog.ColumnDef;
import io.datamesh.catalog.SchemaVersion;
import io.datamesh.catalog.SqlType;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReconcileSqlTest {

    private static final SchemaVersion SCHEMA = new SchemaVersion(1, List.of(
            new ColumnDef("name", SqlType.TEXT, true),
            new ColumnDef("id", SqlType.INTEGER, false),
            new ColumnDef("created", SqlType.TIMESTAMP_MICROS, true),
            new ColumnDef("balance", SqlType.NUMERIC, true),
            new ColumnDef("ratio", SqlType.DOUBLE, true),
            new ColumnDef("blob", SqlType.BYTES, true),
            new ColumnDef("active", SqlType.BOOLEAN, true)));

    @Test
    void onlyTypesWithTheSameTextFormOnBothSidesAreCompared() {
        assertEquals(List.of("active", "balance", "id", "name"), ReconcileSql.comparableColumns(SCHEMA));
    }

    @Test
    void sourceQueryBuildsTheSameKeyShapeAsTheConsumerStores() {
        String sql = ReconcileSql.sourceRows("public.lines", List.of("order_id", "line_no"), List.of("sku"));
        assertTrue(sql.contains("'line_no=' || \"line_no\"::text, 'order_id=' || \"order_id\"::text"),
                "key columns sorted by name, like EnvelopeMapper.canonicalKey: " + sql);
        assertTrue(sql.contains("FROM \"public\".\"lines\""));
    }

    @Test
    void sinkQueryIgnoresTombstonesAndReadsFromTheRawTable() {
        String sql = ReconcileSql.sinkRows("pg_crm__public__customers", List.of("id", "name"));
        assertTrue(sql.contains("dm_raw.\"pg_crm__public__customers\""));
        assertTrue(sql.contains("WHERE NOT deleted"));
        assertTrue(sql.contains("data->>'id'"));
    }

    @Test
    void bothSidesUseTheSameBucketExpressionAndParameterOrder() {
        String up = ReconcileSql.sourceRows("public.t", List.of("id"), List.of("a"));
        String down = ReconcileSql.sinkRows("pg__public__t", List.of("a"));
        String expr = ReconcileSql.bucketExpr("k");
        assertTrue(up.endsWith(expr + " = ?"), up);
        assertTrue(down.endsWith(expr + " = ?"), down);
    }

    @Test
    void contentIsBuiltInSortedColumnOrderSoInputOrderCannotMatter() {
        String a = ReconcileSql.sinkRows("pg__public__t", List.of("b", "a"));
        String b = ReconcileSql.sinkRows("pg__public__t", List.of("a", "b"));
        assertEquals(a, b);
    }

    @Test
    void aTableWithoutAPrimaryKeyCannotBeReconciled() {
        assertThrows(IllegalArgumentException.class, () -> ReconcileSql.sourceRows("public.t", List.of(), List.of("a")));
    }

    @Test
    void hostileNamesAreQuotedNotConcatenated() {
        String sql = ReconcileSql.sourceRows("public.t", List.of("i\"d"), List.of("a"));
        assertTrue(sql.contains("\"i\"\"d\"::text"), sql);
        assertThrows(IllegalArgumentException.class, () -> ReconcileSql.sourceRows("t; DROP TABLE x", List.of("id"), List.of()));
        assertFalse(ReconcileSql.sourceRows("public.t", List.of("id"), List.of()).contains("jsonb_build_object"),
                "no comparable columns means keys only");
    }

    /** Expected values were produced by PostgreSQL itself: first 32 bits of md5(key), modulo 16. */
    @Test
    void javaBucketsEqualWhatPostgresComputes() {
        assertEquals(14, Bucketing.bucketOf("id=10", 16));
        assertEquals(5, Bucketing.bucketOf("id=14", 16));
        assertEquals(2, Bucketing.bucketOf("id=20", 16));
        assertEquals(2, Bucketing.bucketOf("id=5000", 16));
    }
}
