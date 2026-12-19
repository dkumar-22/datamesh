package io.datamesh.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class DatasetNamingTest {

    @Test
    void joinsWithDoubleUnderscore() {
        assertEquals("pg_crm__public__customers", DatasetNaming.datasetId("pg_crm", "public.customers"));
    }

    @Test
    void underscoreAmbiguityDoesNotCollide() {
        assertFalse(DatasetNaming.datasetId("a", "b_c.d").equals(DatasetNaming.datasetId("a", "b.c_d")));
    }

    @Test
    void longNamesAreShortenedDeterministicallyAndStayDistinct() {
        String longA = "t".repeat(60) + "a";
        String longB = "t".repeat(60) + "b";
        String a = DatasetNaming.datasetId("src", "public." + longA);
        String b = DatasetNaming.datasetId("src", "public." + longB);
        assertTrue(a.length() <= 63 && b.length() <= 63);
        assertFalse(a.equals(b), "truncation must not merge two different tables");
        assertEquals(a, DatasetNaming.datasetId("src", "public." + longA));
    }

    @Test
    void rejectsUnqualifiedTable() {
        assertThrows(IllegalArgumentException.class, () -> DatasetNaming.datasetId("src", "customers"));
    }

    @Test
    void identifiersAreValidatedAndQuoted() {
        assertThrows(IllegalArgumentException.class, () -> Identifiers.requireColumn("a\"; drop table x; --"));
        assertThrows(IllegalArgumentException.class, () -> Identifiers.requireDatasetId("Upper"));
        assertEquals("\"a\"\"b\"", Identifiers.quote("a\"b"));
        assertEquals("'it''s'", Identifiers.literal("it's"));
    }
}
