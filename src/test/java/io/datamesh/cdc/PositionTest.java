package io.datamesh.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class PositionTest {

    @Test
    void postgresPositionsOrderByLsn() {
        assertTrue(Position.postgres(200).isAfter(Position.postgres(100)));
        assertFalse(Position.postgres(100).isAfter(Position.postgres(100)));
        assertFalse(Position.postgres(99).isAfter(Position.postgres(100)));
    }

    @Test
    void mysqlOrdersByFileThenPositionThenRow() {
        Position a = Position.mysql("mysql-bin.000003", 900, 0);
        Position b = Position.mysql("mysql-bin.000004", 10, 0); // newer file wins even with a smaller offset
        Position c = Position.mysql("mysql-bin.000004", 10, 2); // same event, later row in a multi-row change
        assertTrue(b.isAfter(a));
        assertTrue(c.isAfter(b));
        assertEquals(0, a.compareTo(Position.mysql("mysql-bin.000003", 900, 0)));
    }

    @Test
    void binlogSequenceIsNumericNotLexicographic() {
        // "mysql-bin.1000000" > "mysql-bin.999999" numerically, but not as strings.
        assertTrue(Position.mysql("mysql-bin.1000000", 1, 0).isAfter(Position.mysql("mysql-bin.999999", 1, 0)));
    }

    @Test
    void rejectsBadInput() {
        assertThrows(IllegalArgumentException.class, () -> Position.mysql("no-sequence", 1, 0));
        assertThrows(IllegalArgumentException.class, () -> Position.mysql("mysql-bin.", 1, 0));
        assertThrows(IllegalArgumentException.class, () -> Position.mysql("mysql-bin.abc", 1, 0));
        assertThrows(IllegalArgumentException.class, () -> Position.postgres(-1));
    }
}
