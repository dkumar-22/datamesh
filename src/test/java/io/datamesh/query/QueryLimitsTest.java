package io.datamesh.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class QueryLimitsTest {

    private final QueryLimits limits = new QueryLimits(100, 1000, 10, 50);

    @Test
    void rowCapDefaultsAndClamps() {
        assertEquals(100, limits.effectiveMaxRows(null));
        assertEquals(5, limits.effectiveMaxRows(5));
        assertEquals(1000, limits.effectiveMaxRows(5_000_000), "never above the hard cap");
        assertEquals(1, limits.effectiveMaxRows(0));
        assertEquals(1, limits.effectiveMaxRows(-7));
    }

    @Test
    void rejectsEmptyAndOversizedSql() {
        assertEquals(400, assertThrows(QueryException.class, () -> limits.validate("  ")).status());
        assertEquals(400, assertThrows(QueryException.class, () -> limits.validate(null)).status());
        assertEquals(400, assertThrows(QueryException.class, () -> limits.validate("x".repeat(51))).status());
        limits.validate("select 1");
    }

    @Test
    void rejectsIncoherentLimits() {
        assertThrows(IllegalArgumentException.class, () -> new QueryLimits(100, 50, 10, 50));
        assertThrows(IllegalArgumentException.class, () -> new QueryLimits(100, 1000, 0, 50));
    }

    @Test
    void sqlStatesMapToHttpStatuses() {
        assertEquals(400, QueryException.statusForSqlState("42601")); // syntax error
        assertEquals(400, QueryException.statusForSqlState("42501")); // insufficient privilege
        assertEquals(400, QueryException.statusForSqlState("25006")); // read-only transaction
        assertEquals(408, QueryException.statusForSqlState("57014")); // cancelled: timeout
        assertEquals(503, QueryException.statusForSqlState("08006"));
        assertEquals(503, QueryException.statusForSqlState("57P01"));
        assertEquals(500, QueryException.statusForSqlState("XX000"));
        assertEquals(500, QueryException.statusForSqlState(null));
    }
}
