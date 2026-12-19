package io.datamesh.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class JsonReaderTest {

    @Test
    void readsScalarsExactly() {
        Map<String, Object> m = JsonReader.readObject(
                "{\"a\":1,\"big\":9007199254740993,\"d\":12.50,\"n\":null,\"t\":true,\"s\":\"x\\ny\\u0041\"}");
        assertEquals(1L, m.get("a"));
        assertEquals(9_007_199_254_740_993L, m.get("big"));
        assertEquals(new BigDecimal("12.50"), m.get("d"));
        assertTrue(m.containsKey("n") && m.get("n") == null, "null values must be kept");
        assertEquals(Boolean.TRUE, m.get("t"));
        assertEquals("x\nyA", m.get("s"));
    }

    @Test
    void integersBeyondSixtyFourBitsStayExact() {
        assertEquals(new BigDecimal("123456789012345678901234567890"), JsonReader.read("123456789012345678901234567890"));
    }

    @Test
    void rejectsMalformedInput() {
        for (String bad : new String[] {"{", "{\"a\":}", "[1,]x", "{\"a\":1} extra", "\"unterminated", "{a:1}", "tru", ""}) {
            assertThrows(IllegalArgumentException.class, () -> JsonReader.read(bad), "should reject: " + bad);
        }
    }

    @Test
    void roundTripsWhatTheWriterProduces() {
        Random rnd = new Random(11);
        for (int n = 0; n < 300; n++) {
            Map<String, Object> row = new LinkedHashMap<>();
            for (int k = 0; k < 6; k++) {
                row.put("c" + k, switch (rnd.nextInt(6)) {
                    case 0 -> rnd.nextLong();
                    case 1 -> null;
                    case 2 -> rnd.nextBoolean();
                    case 3 -> "t\"\\\n\u0001é" + rnd.nextInt(1000);
                    case 4 -> List.of(rnd.nextInt(10), "x", Map.of("k", rnd.nextLong()));
                    default -> BigDecimal.valueOf(rnd.nextInt(100000), 2);
                });
            }
            String json = JsonWriter.write(row);
            assertEquals(JsonWriter.write(JsonReader.readObject(json)), json, "write(read(write(x))) must equal write(x)");
        }
    }
}
