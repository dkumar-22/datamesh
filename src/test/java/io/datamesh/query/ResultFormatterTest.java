package io.datamesh.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class ResultFormatterTest {

    @Test
    void passesThroughJsonSafeValues() {
        assertNull(ResultFormatter.format(null));
        assertEquals("x", ResultFormatter.format("x"));
        assertEquals(7, ResultFormatter.format(7));
        assertEquals(new BigDecimal("12.50"), ResultFormatter.format(new BigDecimal("12.50")));
        assertEquals(true, ResultFormatter.format(true));
    }

    @Test
    void nonFiniteFloatingPointBecomesText() {
        assertEquals("NaN", ResultFormatter.format(Double.NaN));
        assertEquals("Infinity", ResultFormatter.format(Double.POSITIVE_INFINITY));
        assertEquals(1.5, ResultFormatter.format(1.5));
    }

    @Test
    void everythingElseBecomesItsTextForm() {
        assertEquals("2026-01-01T00:00:00Z", ResultFormatter.format(Instant.parse("2026-01-01T00:00:00Z")));
        assertEquals("\\x6869", ResultFormatter.format("hi".getBytes()));
    }
}
