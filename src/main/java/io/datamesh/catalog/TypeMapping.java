package io.datamesh.catalog;

/**
 * Maps a source column's wire type to a {@link SqlType}.
 *
 * <p>Input is the Avro primitive/complex type name plus the Kafka Connect logical-type name
 * ({@code connect.name}) that Debezium attaches to temporal and special types. Unknown logical types
 * fall back to {@code TEXT}, which is lossless for any JSON scalar, rather than guessing.
 */
public final class TypeMapping {

    private TypeMapping() {}

    /**
     * @param avroType one of boolean,int,long,float,double,string,bytes,record,array,map,enum,fixed
     * @param connectName Debezium/Connect logical type name, or null
     */
    public static SqlType map(String avroType, String connectName) {
        if (connectName != null) {
            switch (connectName) {
                case "io.debezium.time.MicroTimestamp" -> { return SqlType.TIMESTAMP_MICROS; }
                case "io.debezium.time.Timestamp", "org.apache.kafka.connect.data.Timestamp" -> {
                    return SqlType.TIMESTAMP_MILLIS;
                }
                case "io.debezium.time.Date", "org.apache.kafka.connect.data.Date" -> { return SqlType.DATE_DAYS; }
                case "io.debezium.time.ZonedTimestamp" -> { return SqlType.TIMESTAMPTZ; }
                case "io.debezium.data.Json" -> { return SqlType.JSON; }
                case "org.apache.kafka.connect.data.Decimal" -> { return SqlType.NUMERIC; }
                default -> { /* fall through to the physical type */ }
            }
        }
        return switch (avroType) {
            case "boolean" -> SqlType.BOOLEAN;
            case "int" -> connectName == null ? SqlType.INTEGER : SqlType.TEXT;
            case "long" -> connectName == null ? SqlType.BIGINT : SqlType.TEXT;
            case "float", "double" -> SqlType.DOUBLE;
            case "string", "enum" -> SqlType.TEXT;
            case "bytes", "fixed" -> SqlType.BYTES;
            case "record", "array", "map" -> SqlType.JSON;
            default -> SqlType.TEXT;
        };
    }
}
