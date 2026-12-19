package io.datamesh.reconcile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

class JdbcRowSourceTest {

    private final List<String> calls = new ArrayList<>();

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, InvocationHandler h) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, h);
    }

    private DataSource source(String[][] rows, SQLException failOnExecute) {
        int[] cursor = {-1};
        ResultSet rs = proxy(ResultSet.class, (p, m, a) -> switch (m.getName()) {
            case "next" -> ++cursor[0] < rows.length;
            case "getString" -> rows[cursor[0]][(int) a[0] - 1];
            default -> null;
        });
        PreparedStatement ps = proxy(PreparedStatement.class, (p, m, a) -> {
            switch (m.getName()) {
                case "setInt" -> calls.add("param" + a[0] + "=" + a[1]);
                case "setFetchSize" -> calls.add("fetch=" + a[0]);
                case "setQueryTimeout" -> calls.add("timeout=" + a[0]);
                case "executeQuery" -> {
                    calls.add("execute");
                    if (failOnExecute != null) {
                        throw failOnExecute;
                    }
                    return rs;
                }
                default -> { }
            }
            return null;
        });
        Connection c = proxy(Connection.class, (p, m, a) -> {
            switch (m.getName()) {
                case "setAutoCommit" -> calls.add("autoCommit=" + a[0]);
                case "setReadOnly" -> calls.add("readOnly=" + a[0]);
                case "prepareStatement" -> {
                    calls.add("sql=" + a[0]);
                    return ps;
                }
                case "rollback" -> calls.add("rollback");
                case "close" -> calls.add("close");
                default -> { }
            }
            return null;
        });
        return proxy(DataSource.class, (p, m, a) -> m.getName().equals("getConnection") ? c : null);
    }

    @Test
    void digestMatchesTheDigestBuiltByHandAndBindsBucketCountThenBucket() throws Exception {
        String[][] rows = {{"id=1", "{\"a\": \"x\"}"}, {"id=2", "{\"a\": null}"}};
        Digest d = new JdbcRowSource(source(rows, null), "SELECT 1", 30).digest("ds", 3, 16);
        Digest expected = Digest.EMPTY.plus("id=1", "{\"a\": \"x\"}").plus("id=2", "{\"a\": null}");
        assertEquals(expected, d);
        assertTrue(calls.contains("param1=16"), "first parameter is the bucket count");
        assertTrue(calls.contains("param2=3"), "second parameter is the bucket");
    }

    @Test
    void streamsInsideAReadOnlyTransactionThatIsRolledBackAndClosed() throws Exception {
        new JdbcRowSource(source(new String[0][], null), "SELECT 1", 30).digest("ds", 0, 4);
        assertTrue(calls.contains("autoCommit=false"), "fetch size only streams inside a transaction");
        assertTrue(calls.contains("readOnly=true"));
        assertTrue(calls.contains("fetch=2000"));
        assertTrue(calls.contains("timeout=30"));
        assertTrue(calls.indexOf("rollback") < calls.indexOf("close"));
    }

    @Test
    void failuresStillReleaseTheConnection() {
        SQLException boom = new SQLException("connection reset", "08006");
        assertThrows(SQLException.class, () -> new JdbcRowSource(source(new String[0][], boom), "SELECT 1", 30).digest("ds", 0, 4));
        assertTrue(calls.contains("rollback"));
        assertTrue(calls.contains("close"));
    }

    @Test
    void rowsReturnsKeyToContent() throws Exception {
        Map<String, String> rows = new JdbcRowSource(source(new String[][] {{"id=1", "c1"}, {"id=2", "c2"}}, null), "SELECT 1", 30)
                .rows("ds", 0, 4);
        assertEquals(Map.of("id=1", "c1", "id=2", "c2"), rows);
    }
}
