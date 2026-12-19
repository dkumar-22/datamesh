package io.datamesh.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/** Exercises QueryService's own logic against JDK-proxy fakes of the JDBC interfaces. */
class QueryServiceTest {

    private final List<String> calls = new ArrayList<>();

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, InvocationHandler h) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, h);
    }

    /** A DataSource whose statement returns {@code rowCount} rows of (id, name), or throws on execute. */
    private DataSource dataSource(int rowCount, SQLException failOnExecute, boolean returnsRows) {
        ResultSetMetaData md = proxy(ResultSetMetaData.class, (p, m, a) -> switch (m.getName()) {
            case "getColumnCount" -> 2;
            case "getColumnLabel" -> (int) a[0] == 1 ? "id" : "name";
            default -> null;
        });
        int[] cursor = {0};
        ResultSet rs = proxy(ResultSet.class, (p, m, a) -> switch (m.getName()) {
            case "getMetaData" -> md;
            case "next" -> cursor[0]++ < rowCount;
            case "getObject" -> (int) a[0] == 1 ? (Object) (long) cursor[0] : "row" + cursor[0];
            case "close" -> null;
            default -> null;
        });
        Statement st = proxy(Statement.class, (p, m, a) -> {
            switch (m.getName()) {
                case "setQueryTimeout" -> calls.add("timeout=" + a[0]);
                case "setMaxRows" -> calls.add("maxRows=" + a[0]);
                case "execute" -> {
                    calls.add("execute");
                    if (failOnExecute != null) {
                        throw failOnExecute;
                    }
                    return returnsRows;
                }
                case "getResultSet" -> {
                    return rs;
                }
                default -> { }
            }
            return null;
        });
        Connection c = proxy(Connection.class, (p, m, a) -> {
            switch (m.getName()) {
                case "setReadOnly" -> calls.add("readOnly=" + a[0]);
                case "setAutoCommit" -> calls.add("autoCommit=" + a[0]);
                case "createStatement" -> {
                    return st;
                }
                case "rollback" -> calls.add("rollback");
                case "close" -> calls.add("close");
                default -> { }
            }
            return null;
        });
        return proxy(DataSource.class, (p, m, a) -> m.getName().equals("getConnection") ? c : null);
    }

    private final QueryLimits limits = new QueryLimits(3, 5, 7, 1000);

    @Test
    void appliesTimeoutReadOnlyAndFetchesOneExtraRow() {
        QueryResult r = new QueryService(dataSource(2, null, true), limits).execute("select 1", null);
        assertTrue(calls.contains("readOnly=true"));
        assertTrue(calls.contains("autoCommit=false"));
        assertTrue(calls.contains("timeout=7"), "client-side timeout must be set");
        assertTrue(calls.contains("maxRows=4"), "default cap 3 plus one to detect truncation");
        assertEquals(List.of("id", "name"), r.columns());
        assertEquals(2, r.rows().size());
        assertFalse(r.truncated());
    }

    @Test
    void reportsTruncationWhenMoreRowsExistThanTheCap() {
        QueryResult r = new QueryService(dataSource(10, null, true), limits).execute("select 1", null);
        assertEquals(3, r.rows().size());
        assertTrue(r.truncated());
    }

    @Test
    void exactlyAtTheCapIsNotTruncated() {
        QueryResult r = new QueryService(dataSource(3, null, true), limits).execute("select 1", null);
        assertEquals(3, r.rows().size());
        assertFalse(r.truncated());
    }

    @Test
    void requestedRowCapIsClampedToTheHardCap() {
        new QueryService(dataSource(0, null, true), limits).execute("select 1", 1_000_000);
        assertTrue(calls.contains("maxRows=6"), "hard cap 5 plus one");
    }

    @Test
    void alwaysRollsBackAndClosesEvenWhenTheQueryFails() {
        SQLException boom = new SQLException("syntax error", "42601");
        QueryException e = assertThrows(QueryException.class,
                () -> new QueryService(dataSource(0, boom, true), limits).execute("selct", null));
        assertEquals(400, e.status());
        assertTrue(calls.contains("rollback"));
        assertTrue(calls.contains("close"));
    }

    @Test
    void timeoutBecomesRequestTimeout() {
        SQLException cancelled = new SQLException("canceling statement due to statement timeout", "57014");
        assertEquals(408, assertThrows(QueryException.class,
                () -> new QueryService(dataSource(0, cancelled, true), limits).execute("select pg_sleep(99)", null)).status());
    }

    @Test
    void statementsThatReturnNoRowsAreRejected() {
        QueryException e = assertThrows(QueryException.class,
                () -> new QueryService(dataSource(0, null, false), limits).execute("update x set a=1", null));
        assertEquals(400, e.status());
        assertTrue(calls.contains("rollback"));
    }

    @Test
    void invalidSqlNeverReachesTheDatabase() {
        assertThrows(QueryException.class, () -> new QueryService(dataSource(0, null, true), limits).execute("", null));
        assertFalse(calls.contains("execute"));
    }
}
