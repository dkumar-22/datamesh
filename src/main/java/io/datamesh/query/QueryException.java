package io.datamesh.query;

/** A query failed for a reason the caller should see. Carries the HTTP status to report. */
public class QueryException extends RuntimeException {

    private final int status;

    public QueryException(int status, String message) {
        super(message);
        this.status = status;
    }

    public QueryException(int status, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
    }

    public int status() {
        return status;
    }

    /**
     * Maps a PostgreSQL SQLSTATE to an HTTP status: 42xxx (syntax error, unknown or forbidden object) is
     * the caller's mistake; 57014 is the statement being cancelled for time; connection and authentication
     * classes mean the sink is unavailable; anything else is a server error.
     */
    public static int statusForSqlState(String state) {
        if (state == null || state.length() < 2) {
            return 500;
        }
        if (state.equals("57014")) {
            return 408;
        }
        return switch (state.substring(0, 2)) {
            case "42", "22" -> 400;
            case "25" -> 400;   // e.g. an attempted write in a read-only transaction
            case "08", "28", "53", "57" -> 503;
            default -> 500;
        };
    }
}
