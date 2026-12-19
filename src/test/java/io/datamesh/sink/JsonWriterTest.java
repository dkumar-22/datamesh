package io.datamesh.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JsonWriterTest {

    @Test
    void writesScalarsAndPreservesNulls() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", 7);
        m.put("big", 9_007_199_254_740_993L); // beyond double precision: must stay exact
        m.put("name", null);
        m.put("ok", true);
        m.put("price", new BigDecimal("12.50"));
        assertEquals("{\"id\":7,\"big\":9007199254740993,\"name\":null,\"ok\":true,\"price\":12.50}", JsonWriter.write(m));
    }

    @Test
    void escapesQuotesBackslashesAndControlCharacters() {
        assertEquals("\"a\\\"b\\\\c\\n\\u0001\"", JsonWriter.write("a\"b\\c\n\u0001"));
    }

    @Test
    void writesBinaryAsBase64WithoutConsumingTheBuffer() {
        ByteBuffer bb = ByteBuffer.wrap("hi".getBytes());
        assertEquals("\"aGk=\"", JsonWriter.write(bb));
        assertEquals("\"aGk=\"", JsonWriter.write(bb), "buffer position must be left untouched");
    }

    @Test
    void writesNestedStructures() {
        Map<String, Object> inner = new LinkedHashMap<>();
        inner.put("k", List.of(1, 2));
        List<Object> list = new ArrayList<>();
        list.add(inner);
        list.add(null);
        assertEquals("[{\"k\":[1,2]},null]", JsonWriter.write(list));
    }

    @Test
    void refusesWhatJsonCannotRepresent() {
        assertThrows(IllegalArgumentException.class, () -> JsonWriter.write(Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> JsonWriter.write(new Object()));
    }
}
