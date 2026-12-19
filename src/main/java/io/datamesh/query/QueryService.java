package io.datamesh.query;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import javax.sql.DataSource;

/**
 * Runs ad-hoc read-only SQL over the typed views.
 *
 * <p>Layers of protection, strongest first:
 *
 * <ol>
 *   <li>The connection logs in as {@code datamesh_reader}, which can only SELECT from schema {@code dm}.
 *       It cannot read raw tables or the catalog, write, run DDL, or reach the file system. This is the
 *       boundary; SQL text is deliberately not inspected because string filtering is bypassable.
 *   <li>The session is read-only and never auto-commits.
 *   <li>A client-side query timeout cancels the statement from outside the session. SQL cannot lift it,
 *       unlike the role's {@code statement_timeout} default.
 *   <li>A row cap (one extra row is fetched to detect truncation) bounds memory.
 * </ol>
 *
 * <p>Cross-source joins need no special engine: every source is materialised into the same PostgreSQL, so
 * a join across {@code pg_crm__public__customers} and {@code my_shop__shop__orders} is ordinary SQL.
 */
public final class QueryService implements AutoCloseable {

    private final DataSource readerDataSource;
    private final QueryLimits limits;

    public QueryService(DataSource readerDataSource, QueryLimits limits) {
        this.readerDataSource = Objects.requireNonNull(readerDataSource, "readerDataSource");
        this.limits = Objects.requireNonNull(limits, "limits");
    }

    public QueryResult execute(String sql, Integer requestedMaxRows) {
        limits.validate(sql);
        int maxRows = limits.effectiveMaxRows(requestedMaxRows);
        long started = System.nanoTime();

        try (Connection c = readerDataSource.getConnection()) {
            c.setReadOnly(true);
            c.setAutoCommit(false);
            try (Statement st = c.createStatement()) {
                st.setQueryTimeout(limits.timeoutSeconds());
                st.setMaxRows(maxRows + 1);
                try (ResultSet rs = st.execute(sql) ? st.getResultSet() : null) {
                    if (rs == null) {
                        throw new QueryException(400, "Only queries that return rows are allowed");
                    }
                    return read(rs, maxRows, started);
                }
            } finally {
                c.rollback(); // nothing to keep; also releases the snapshot promptly
            }
        } catch (SQLException e) {
            throw new QueryException(QueryException.statusForSqlState(e.getSQLState()), e.getMessage(), e);
        }
    }

    private static QueryResult read(ResultSet rs, int maxRows, long started) throws SQLException {
        ResultSetMetaData md = rs.getMetaData();
        int n = md.getColumnCount();
        List<String> columns = new ArrayList<>(n);
        for (int i = 1; i <= n; i++) {
            columns.add(md.getColumnLabel(i));
        }
        List<List<Object>> rows = new ArrayList<>();
        boolean truncated = false;
        while (rs.next()) {
            if (rows.size() == maxRows) {
                truncated = true;
                break;
            }
            List<Object> row = new ArrayList<>(n);
            for (int i = 1; i <= n; i++) {
                row.add(ResultFormatter.format(rs.getObject(i)));
            }
            rows.add(row);
        }
        return new QueryResult(columns, rows, truncated, (System.nanoTime() - started) / 1_000_000);
    }

    @Override
    public void close() {
        if (readerDataSource instanceof AutoCloseable ac) {
            try {
                ac.close();
            } catch (Exception ignored) {
                // shutting down
            }
        }
    }
}
