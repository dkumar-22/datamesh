package io.datamesh.query;

import java.math.BigDecimal;

/**
 * Converts JDBC values to something JSON can carry without surprises. Strings, booleans and finite
 * numbers pass through (decimals stay exact); everything else (timestamps, jsonb, bytea, arrays) becomes
 * its text form, and non-finite floating point becomes text because JSON has no NaN or Infinity.
 */
public final class ResultFormatter {

    private ResultFormatter() {}

    public static Object format(Object v) {
        if (v == null || v instanceof String || v instanceof Boolean) {
            return v;
        }
        if (v instanceof Double d) {
            return Double.isNaN(d) || Double.isInfinite(d) ? d.toString() : v;
        }
        if (v instanceof Float f) {
            return Float.isNaN(f) || Float.isInfinite(f) ? f.toString() : v;
        }
        if (v instanceof Integer || v instanceof Long || v instanceof Short || v instanceof Byte
                || v instanceof BigDecimal) {
            return v;
        }
        if (v instanceof byte[] bytes) {
            return "\\x" + hex(bytes);
        }
        return String.valueOf(v);
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }
}
