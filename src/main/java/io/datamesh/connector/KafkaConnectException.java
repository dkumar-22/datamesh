package io.datamesh.connector;

/** A call to the Kafka Connect REST API failed. {@code status} is the HTTP status (503 if unreachable). */
public class KafkaConnectException extends RuntimeException {

    private final int status;

    public KafkaConnectException(int status, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
    }

    public int status() {
        return status;
    }
}
