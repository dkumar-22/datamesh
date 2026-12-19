package io.datamesh.sink;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Map;

/**
 * Minimal JSON serialiser for row images ({@code Map<String,Object>}).
 *
 * <p>Handles exactly the value types the CDC consumer produces: strings, numbers, booleans, nulls,
 * nested maps and lists, and binary ({@code byte[]} / {@code ByteBuffer}, written as base64 to match the
 * {@code BYTES} column extraction). Anything else fails loudly instead of being stringified, because a
 * silently wrong value in a materialised row is worse than a dead-lettered event.
 */
public final class JsonWriter {

    private JsonWriter() {}

    public static String write(Object value) {
        StringBuilder sb = new StringBuilder();
        append(sb, value);
        return sb.toString();
    }

    private static void append(StringBuilder sb, Object v) {
        if (v == null) {
            sb.append("null");
        } else if (v instanceof String s) {
            string(sb, s);
        } else if (v instanceof Boolean b) {
            sb.append(b);
        } else if (v instanceof Double d) {
            requireFinite(d);
            sb.append(d);
        } else if (v instanceof Float f) {
            requireFinite(f.doubleValue());
            sb.append(f);
        } else if (v instanceof Number n) {
            sb.append(n); // Integer, Long, BigDecimal, BigInteger: plain decimal text
        } else if (v instanceof byte[] bytes) {
            string(sb, Base64.getEncoder().encodeToString(bytes));
        } else if (v instanceof ByteBuffer bb) {
            byte[] copy = new byte[bb.remaining()];
            bb.duplicate().get(copy);
            string(sb, Base64.getEncoder().encodeToString(copy));
        } else if (v instanceof Map<?, ?> m) {
            sb.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> e : m.entrySet()) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                string(sb, String.valueOf(e.getKey()));
                sb.append(':');
                append(sb, e.getValue());
            }
            sb.append('}');
        } else if (v instanceof Iterable<?> it) {
            sb.append('[');
            boolean first = true;
            for (Object o : it) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                append(sb, o);
            }
            sb.append(']');
        } else {
            throw new IllegalArgumentException("Unsupported value type: " + v.getClass().getName());
        }
    }

    private static void requireFinite(double d) {
        if (Double.isNaN(d) || Double.isInfinite(d)) {
            throw new IllegalArgumentException("JSON cannot represent " + d);
        }
    }

    private static void string(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }
}
