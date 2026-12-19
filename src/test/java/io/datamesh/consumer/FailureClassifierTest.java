package io.datamesh.consumer;

import static io.datamesh.consumer.FailureClassifier.Kind.DATA;
import static io.datamesh.consumer.FailureClassifier.Kind.INFRASTRUCTURE;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.datamesh.catalog.CatalogException;
import io.datamesh.sink.StoreException;
import java.net.ConnectException;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;

class FailureClassifierTest {

    private static StoreException store(String sqlState) {
        return new StoreException("write failed", new SQLException("db", sqlState));
    }

    @Test
    void connectionLossIsInfrastructure() {
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(store("08006")));
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(new StoreException("x", new ConnectException("refused"))));
    }

    @Test
    void deadlocksAndResourceExhaustionAreInfrastructure() {
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(store("40P01")));
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(store("53300")));
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(store("57P01"))); // admin shutdown
    }

    @Test
    void rowThatTheDatabaseRejectsIsData() {
        assertEquals(DATA, FailureClassifier.classify(store("22P02")));  // invalid text representation
        assertEquals(DATA, FailureClassifier.classify(store("23514")));  // check violation
    }

    @Test
    void sqlStateWinsOverTheWrapperType() {
        // StoreException alone would be infrastructure, but the database said the data is bad
        assertEquals(DATA, FailureClassifier.classify(new RuntimeException("listener failed", store("22021"))));
    }

    @Test
    void unknownSqlStateOnAStoreFailurePausesInsteadOfDeadLettering() {
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(store("XX000")));
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(store(null)));
    }

    @Test
    void catalogFailureIsInfrastructure() {
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(new CatalogException("catalog", new SQLException("x", "08001"))));
    }

    @Test
    void malformedRecordIsData() {
        assertEquals(DATA, FailureClassifier.classify(new IllegalArgumentException("no 'after' image")));
        assertEquals(DATA, FailureClassifier.classify(new RuntimeException("wrapper", new IllegalArgumentException("bad"))));
    }

    @Test
    void anythingUnrecognisedDefaultsToTheRecoverableChoice() {
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(new IllegalStateException("???")));
    }

    @Test
    void cyclicCauseChainsTerminate() {
        RuntimeException a = new RuntimeException("a");
        RuntimeException b = new RuntimeException("b", a);
        a.initCause(b);
        assertEquals(INFRASTRUCTURE, FailureClassifier.classify(a));
    }
}
