package io.datamesh.distrib;

/** Thrown by a worker when retrying the same fragment can never help (bad input, unsupported type). */
public class NonRetryableException extends Exception {

    public NonRetryableException(String message) {
        super(message);
    }

    public NonRetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}
