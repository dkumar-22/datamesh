package io.datamesh.cdc;

/**
 * The operation codes Debezium puts in the {@code op} field of a change event envelope.
 *
 * <p>Snapshot rows arrive as {@code r} (read). From the sink's point of view a snapshot read and a
 * create are the same thing: "this row now looks like {@code after}".
 */
public enum Op {
    SNAPSHOT_READ("r"),
    CREATE("c"),
    UPDATE("u"),
    DELETE("d");

    private final String code;

    Op(String code) {
        this.code = code;
    }

    public String code() {
        return code;
    }

    public static Op fromCode(String code) {
        for (Op op : values()) {
            if (op.code.equals(code)) {
                return op;
            }
        }
        // Includes 't' (truncate) and 'm' (logical message). Failing loudly is deliberate:
        // silently ignoring a truncate would make the copy diverge from the source.
        throw new IllegalArgumentException("Unsupported Debezium op code: '" + code + "'");
    }
}
