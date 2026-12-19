package io.datamesh.reconcile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.datamesh.catalog.CatalogRepository;
import io.datamesh.catalog.ColumnDef;
import io.datamesh.catalog.DatasetRef;
import io.datamesh.catalog.SchemaVersion;
import io.datamesh.catalog.SqlType;
import io.datamesh.distrib.JobConfig;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ReconcileServiceTest {

    private static final JobConfig JOB = new JobConfig(2, 1, Duration.ofSeconds(5), Duration.ofMillis(1), 10);

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, InvocationHandler h) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, h);
    }

    private static CatalogRepository catalog(boolean hasSchema) {
        return new CatalogRepository() {
            public Optional<SchemaVersion> latestSchema(String id) {
                return hasSchema ? Optional.of(new SchemaVersion(1, List.of(
                        new ColumnDef("id", SqlType.INTEGER, false), new ColumnDef("name", SqlType.TEXT, true)))) : Optional.empty();
            }
            public void registerSchema(DatasetRef ref, SchemaVersion v) { }
            public void markDrift(DatasetRef ref, SchemaVersion v, String reason) { }
            public Optional<SchemaVersion> pendingDrift(String id) { return Optional.empty(); }
            public void clearDrift(String id) { }
        };
    }

    /** One fake database: answers the primary-key query with {@code pk} and every bucket query with {@code rows}. */
    private static javax.sql.DataSource db(List<String> pk, String[][] rows) {
        return proxy(javax.sql.DataSource.class, (p, m, a) -> {
            if (!m.getName().equals("getConnection")) {
                return null;
            }
            return proxy(Connection.class, (p2, m2, a2) -> {
                if (!m2.getName().equals("prepareStatement")) {
                    return null;
                }
                boolean pkQuery = ((String) a2[0]).contains("pg_index");
                int[] cursor = {-1};
                int size = pkQuery ? pk.size() : rows.length;
                ResultSet rs = proxy(ResultSet.class, (p3, m3, a3) -> switch (m3.getName()) {
                    case "next" -> ++cursor[0] < size;
                    case "getString" -> pkQuery ? pk.get(cursor[0]) : rows[cursor[0]][(int) a3[0] - 1];
                    default -> null;
                });
                return proxy(PreparedStatement.class, (p3, m3, a3) -> m3.getName().equals("executeQuery") ? rs : null);
            });
        });
    }

    private static final String[][] ROWS = {{"id=1", "{\"id\": \"1\"}"}, {"id=2", "{\"id\": \"2\"}"}};

    private ReconcileService service(boolean hasSchema, List<String> pk, String[][] sinkRows) {
        return new ReconcileService(catalog(hasSchema), db(pk, sinkRows), id -> db(pk, ROWS), JOB, 2, 4, 8, 30);
    }

    @Test
    void identicalSidesAreClean() throws Exception {
        ReconcileReport r = service(true, List.of("id"), ROWS).reconcile("pg_crm", "public.customers", null);
        assertEquals(ReconcileReport.Status.CLEAN, r.status());
        assertEquals(4, r.buckets());
    }

    @Test
    void anExtraRowInTheSinkIsReportedAsDivergence() throws Exception {
        String[][] sink = {{"id=1", "{\"id\": \"1\"}"}, {"id=2", "{\"id\": \"2\"}"}, {"id=3", "{\"id\": \"3\"}"}};
        ReconcileReport r = service(true, List.of("id"), sink).reconcile("pg_crm", "public.customers", 1);
        assertEquals(ReconcileReport.Status.DIVERGED, r.status());
        assertTrue(r.divergences().get(0).extraInSink().contains("id=3"));
    }

    @Test
    void unknownDatasetIsNotFound() {
        assertThrows(NoSuchElementException.class, () -> service(false, List.of("id"), ROWS).reconcile("pg_crm", "public.customers", null));
    }

    @Test
    void tableWithoutPrimaryKeyIsRejectedWithAClearMessage() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> service(true, List.of(), ROWS).reconcile("pg_crm", "public.customers", null));
        assertTrue(e.getMessage().contains("no primary key"));
    }

    @Test
    void bucketCountIsBounded() {
        assertThrows(IllegalArgumentException.class, () -> service(true, List.of("id"), ROWS).reconcile("pg_crm", "public.customers", 0));
        assertThrows(IllegalArgumentException.class, () -> service(true, List.of("id"), ROWS).reconcile("pg_crm", "public.customers", 9));
    }
}
