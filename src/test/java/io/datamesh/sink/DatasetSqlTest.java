package io.datamesh.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.datamesh.catalog.ColumnDef;
import io.datamesh.catalog.SqlType;
import java.util.List;
import org.junit.jupiter.api.Test;

class DatasetSqlTest {

    @Test
    void upsertOnlyReplacesWhenPositionIsStrictlyGreater() {
        String sql = DatasetSql.upsert("pg_crm__public__customers");
        assertTrue(sql.contains("ON CONFLICT (row_key) DO UPDATE"));
        assertTrue(sql.contains("(EXCLUDED.pos_major, EXCLUDED.pos_minor, EXCLUDED.pos_tiebreak)"));
        assertTrue(sql.contains("> (t.pos_major"), "strictly greater, never >=");
        assertEquals(6L, sql.chars().filter(c -> c == '?').count());
    }

    @Test
    void viewReadsLiveRowsOnly() {
        String sql = DatasetSql.createView("d", List.of(new ColumnDef("id", SqlType.INTEGER, false)));
        assertTrue(sql.endsWith("WHERE NOT deleted"));
    }

    @Test
    void viewIsDroppedAndCreatedNotReplacedBecauseReplaceCannotChangeColumnTypes() {
        assertTrue(DatasetSql.dropView("d").startsWith("DROP VIEW IF EXISTS "));
        assertTrue(DatasetSql.createView("d", List.of(new ColumnDef("id", SqlType.BIGINT, false)))
                .startsWith("CREATE VIEW "));
    }

    @Test
    void invalidDatasetIdIsRejectedBeforeAnySqlIsBuilt() {
        assertThrows(IllegalArgumentException.class, () -> DatasetSql.rawTable("x\"; drop table y; --"));
    }

    @Test
    void columnNameCannotBreakOutOfTheViewDefinition() {
        assertThrows(IllegalArgumentException.class, () -> new ColumnDef("a' || (select 1) || '", SqlType.TEXT, true));
    }

    @Test
    void temporalExtractionMatchesDebeziumEncodings() {
        assertTrue(SqlType.TIMESTAMP_MICROS.extract("c").contains("/ 1000000.0"));
        assertTrue(SqlType.TIMESTAMP_MILLIS.extract("c").contains("/ 1000.0"));
        assertTrue(SqlType.DATE_DAYS.extract("c").contains("DATE '1970-01-01'"));
    }
}
