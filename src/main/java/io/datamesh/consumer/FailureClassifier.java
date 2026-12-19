package io.datamesh.consumer;

import io.datamesh.catalog.CatalogException;
import io.datamesh.sink.StoreException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Decides whether a failed record is bad data or a broken dependency.
 *
 * <p>The distinction drives the error policy. <b>Data</b> errors can never succeed on retry, so the
 * record is dead-lettered (as a pointer) and the partition moves on. <b>Infrastructure</b> errors say
 * nothing about the record, so it is retried indefinitely with capped backoff: the partition pauses
 * until the dependency recovers and nothing is dead-lettered because the database was down.
 *
 * <p>Unknown failures default to {@link Kind#INFRASTRUCTURE}. Pausing is recoverable and visible (lag
 * grows, an alert fires); wrongly dead-lettering a good record is silent. The one exception is a
 * programming-style failure on the record itself ({@link IllegalArgumentException}), which is data.
 */
public final class FailureClassifier {

    public enum Kind { DATA, INFRASTRUCTURE }

    private FailureClassifier() {}

    public static Kind classify(Throwable failure) {
        Set<Throwable> seen = java.util.Collections.newSetFromMap(new IdentityHashMap<>());
        Kind found = null;
        for (Throwable t = failure; t != null && seen.add(t); t = t.getCause()) {
            if (t instanceof SQLException sql) {
                Kind k = classifySqlState(sql.getSQLState());
                if (k != null) {
                    return k; // the database's own verdict is the most specific signal
                }
            }
            if (t instanceof StoreException || t instanceof CatalogException
                    || t instanceof ConnectException || t instanceof SocketTimeoutException) {
                found = Kind.INFRASTRUCTURE;
            } else if (t instanceof IllegalArgumentException && found == null) {
                found = Kind.DATA;
            }
        }
        return found != null ? found : Kind.INFRASTRUCTURE;
    }

    /**
     * SQLSTATE classes: 22 data exception, 23 integrity constraint violation: the row itself is
     * unacceptable. 08 connection, 40 rollback/deadlock, 53 resources, 57 operator intervention, 58 system
     * error: the server is unavailable or busy. Anything else is not decided here.
     */
    static Kind classifySqlState(String state) {
        if (state == null || state.length() < 2) {
            return null;
        }
        return switch (state.substring(0, 2)) {
            case "22", "23" -> Kind.DATA;
            case "08", "40", "53", "57", "58" -> Kind.INFRASTRUCTURE;
            default -> null;
        };
    }

    public static boolean isInfrastructure(Throwable failure) {
        return classify(failure) == Kind.INFRASTRUCTURE;
    }
}
