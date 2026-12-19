package io.datamesh.sink;

/** The state store could not be reached or rejected a statement. An infrastructure failure: retry, do not dead-letter. */
public class StoreException extends RuntimeException {

    public StoreException(String message, Throwable cause) {
        super(message, cause);
    }
}
