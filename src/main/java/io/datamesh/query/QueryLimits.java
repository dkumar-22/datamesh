package io.datamesh.query;

/**
 * Bounds on one ad-hoc query. All enforced by the service, because the database-side settings of the
 * reader role are only defaults: a session can {@code SET statement_timeout = 0} itself. The client-side
 * JDBC timeout cancels the statement from outside the session and cannot be overridden by SQL.
 *
 * <p>The security boundary is not these limits and not any inspection of the SQL text. It is the reader
 * role's privileges (SELECT on schema {@code dm} only). These limits protect availability.
 */
public record QueryLimits(int defaultMaxRows, int hardMaxRows, int timeoutSeconds, int maxSqlLength) {

    public QueryLimits {
        if (defaultMaxRows < 1 || hardMaxRows < defaultMaxRows || timeoutSeconds < 1 || maxSqlLength < 1) {
            throw new IllegalArgumentException("Invalid query limits");
        }
    }

    /** The row cap to apply: the default when unspecified, never above the hard cap, never below 1. */
    public int effectiveMaxRows(Integer requested) {
        if (requested == null) {
            return defaultMaxRows;
        }
        return Math.max(1, Math.min(requested, hardMaxRows));
    }

    public void validate(String sql) {
        if (sql == null || sql.isBlank()) {
            throw new QueryException(400, "SQL must not be empty");
        }
        if (sql.length() > maxSqlLength) {
            throw new QueryException(400, "SQL is longer than " + maxSqlLength + " characters");
        }
    }
}
