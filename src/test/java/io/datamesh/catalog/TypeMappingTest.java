package io.datamesh.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class TypeMappingTest {

    @Test
    void physicalTypes() {
        assertEquals(SqlType.INTEGER, TypeMapping.map("int", null));
        assertEquals(SqlType.BIGINT, TypeMapping.map("long", null));
        assertEquals(SqlType.DOUBLE, TypeMapping.map("float", null));
        assertEquals(SqlType.TEXT, TypeMapping.map("string", null));
        assertEquals(SqlType.BOOLEAN, TypeMapping.map("boolean", null));
        assertEquals(SqlType.BYTES, TypeMapping.map("bytes", null));
        assertEquals(SqlType.JSON, TypeMapping.map("record", null));
    }

    @Test
    void debeziumTemporalTypesCarryTheirEncoding() {
        assertEquals(SqlType.TIMESTAMP_MICROS, TypeMapping.map("long", "io.debezium.time.MicroTimestamp"));
        assertEquals(SqlType.TIMESTAMP_MILLIS, TypeMapping.map("long", "io.debezium.time.Timestamp"));
        assertEquals(SqlType.DATE_DAYS, TypeMapping.map("int", "io.debezium.time.Date"));
        assertEquals(SqlType.TIMESTAMPTZ, TypeMapping.map("string", "io.debezium.time.ZonedTimestamp"));
    }

    @Test
    void unknownLogicalTypeFallsBackToTextNotAGuess() {
        // e.g. io.debezium.time.NanoTimestamp is a long, but reading it as BIGINT would mislabel it
        assertEquals(SqlType.TEXT, TypeMapping.map("long", "io.debezium.time.NanoTimestamp"));
    }
}
