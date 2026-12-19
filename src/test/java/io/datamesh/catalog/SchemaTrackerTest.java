package io.datamesh.catalog;

import static io.datamesh.catalog.SchemaDecision.Kind.ADDITIVE;
import static io.datamesh.catalog.SchemaDecision.Kind.BREAKING;
import static io.datamesh.catalog.SchemaDecision.Kind.NEW;
import static io.datamesh.catalog.SchemaDecision.Kind.NO_CHANGE;
import static io.datamesh.catalog.SchemaDecision.Kind.WIDENING;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class SchemaTrackerTest {

    private static ColumnDef col(String n, SqlType t) {
        return new ColumnDef(n, t, false);
    }

    private final SchemaVersion v1 =
            new SchemaVersion(1, List.of(col("id", SqlType.INTEGER), col("email", SqlType.TEXT)));

    @Test
    void firstSightIsNew() {
        SchemaDecision d = SchemaTracker.evaluate(null, v1.columns());
        assertEquals(NEW, d.kind());
        assertTrue(d.needsNewVersion());
    }

    @Test
    void identicalSchemaIsNoChange() {
        SchemaDecision d = SchemaTracker.evaluate(v1, v1.columns());
        assertEquals(NO_CHANGE, d.kind());
        assertFalse(d.needsNewVersion());
    }

    @Test
    void addedColumnIsAdditiveAndNullable() {
        List<ColumnDef> in = List.of(col("id", SqlType.INTEGER), col("email", SqlType.TEXT), col("phone", SqlType.TEXT));
        SchemaDecision d = SchemaTracker.evaluate(v1, in);
        assertEquals(ADDITIVE, d.kind());
        ColumnDef added = d.resulting().get(2);
        assertEquals("phone", added.name());
        assertTrue(added.nullable(), "older rows have no value for a new column");
    }

    @Test
    void wideningIsAppliedAndKeepsColumnOrder() {
        List<ColumnDef> in = List.of(col("id", SqlType.BIGINT), col("email", SqlType.TEXT));
        SchemaDecision d = SchemaTracker.evaluate(v1, in);
        assertEquals(WIDENING, d.kind());
        assertEquals(SqlType.BIGINT, d.resulting().get(0).type());
        assertEquals("id", d.resulting().get(0).name());
    }

    @Test
    void narrowingIsBreakingAndLeavesSchemaUnchanged() {
        SchemaVersion wide = new SchemaVersion(2, List.of(col("id", SqlType.BIGINT)));
        SchemaDecision d = SchemaTracker.evaluate(wide, List.of(col("id", SqlType.INTEGER)));
        assertEquals(BREAKING, d.kind());
        assertEquals(wide.columns(), d.resulting());
        assertFalse(d.needsNewVersion());
    }

    @Test
    void removedColumnIsBreaking() {
        SchemaDecision d = SchemaTracker.evaluate(v1, List.of(col("id", SqlType.INTEGER)));
        assertEquals(BREAKING, d.kind());
        assertTrue(d.notes().get(0).contains("email"));
    }

    @Test
    void incompatibleTypeChangeIsBreaking() {
        SchemaDecision d = SchemaTracker.evaluate(v1, List.of(col("id", SqlType.TEXT), col("email", SqlType.TEXT)));
        // anything widens to text, so id INTEGER -> TEXT is allowed...
        assertEquals(WIDENING, d.kind());
        SchemaDecision back = SchemaTracker.evaluate(
                new SchemaVersion(2, d.resulting()), List.of(col("id", SqlType.INTEGER), col("email", SqlType.TEXT)));
        // ...but text -> integer is not
        assertEquals(BREAKING, back.kind());
    }

    @Test
    void breakingWinsOverAdditiveInTheSameChange() {
        List<ColumnDef> in = List.of(col("id", SqlType.INTEGER), col("phone", SqlType.TEXT)); // email gone, phone new
        SchemaDecision d = SchemaTracker.evaluate(v1, in);
        assertEquals(BREAKING, d.kind());
        assertEquals(v1.columns(), d.resulting(), "nothing from a breaking change is applied partially");
    }
}
