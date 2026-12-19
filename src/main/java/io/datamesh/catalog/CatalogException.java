package io.datamesh.catalog;

/** The catalog could not be read or updated. Infrastructure failure, not bad data: callers should retry. */
public class CatalogException extends RuntimeException {

    public CatalogException(String message, Throwable cause) {
        super(message, cause);
    }
}
