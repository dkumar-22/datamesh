package io.datamesh.catalog;

/**
 * Column types in the typed view over a materialised dataset.
 *
 * <p>Raw rows are stored as JSONB, where every scalar is a JSON string or number. Each type knows the
 * expression that turns {@code data->>'column'} back into a proper SQL value, including Debezium's
 * epoch-based temporal encodings.
 */
public enum SqlType {
    BOOLEAN("boolean"),
    INTEGER("integer"),
    BIGINT("bigint"),
    NUMERIC("numeric"),
    DOUBLE("double precision"),
    TEXT("text"),
    /** ISO-8601 string with offset (Debezium ZonedTimestamp). */
    TIMESTAMPTZ("timestamptz"),
    /** Microseconds since epoch (Debezium MicroTimestamp). */
    TIMESTAMP_MICROS("timestamp"),
    /** Milliseconds since epoch (Debezium Timestamp, Connect Timestamp). */
    TIMESTAMP_MILLIS("timestamp"),
    /** Days since epoch (Debezium Date). */
    DATE_DAYS("date"),
    JSON("jsonb"),
    /** Base64 text in the JSON document. */
    BYTES("bytea");

    private final String pgType;

    SqlType(String pgType) {
        this.pgType = pgType;
    }

    public String pgType() {
        return pgType;
    }

    /** SQL expression extracting {@code column} from the JSONB column named {@code data}. */
    public String extract(String column) {
        String text = "data->>" + Identifiers.literal(column);
        return switch (this) {
            case TEXT -> text;
            case BOOLEAN, INTEGER, BIGINT, NUMERIC, DOUBLE, TIMESTAMPTZ -> "(" + text + ")::" + pgType;
            case TIMESTAMP_MICROS -> "(to_timestamp((" + text + ")::bigint / 1000000.0) AT TIME ZONE 'UTC')";
            case TIMESTAMP_MILLIS -> "(to_timestamp((" + text + ")::bigint / 1000.0) AT TIME ZONE 'UTC')";
            case DATE_DAYS -> "(DATE '1970-01-01' + (" + text + ")::integer)";
            case JSON -> "data->" + Identifiers.literal(column);
            case BYTES -> "decode(" + text + ", 'base64')";
        };
    }

    /** True if every value of {@code from} can be represented as {@code to} without loss of meaning. */
    public static boolean canWiden(SqlType from, SqlType to) {
        if (from == to) {
            return true;
        }
        if (to == TEXT) {
            return true; // anything has a text form
        }
        return switch (from) {
            case INTEGER -> to == BIGINT || to == NUMERIC || to == DOUBLE;
            case BIGINT -> to == NUMERIC || to == DOUBLE;
            case NUMERIC -> to == DOUBLE;
            default -> false;
        };
    }
}
