package io.datamesh.api;

import io.datamesh.connector.KafkaConnectException;
import io.datamesh.query.QueryException;
import java.util.NoSuchElementException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Maps failures to RFC 9457 problem responses with an honest status (client error vs. dependency down). */
@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(IllegalArgumentException.class)
    ProblemDetail badRequest(IllegalArgumentException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    /** Validation in record constructors surfaces here wrapped by Jackson; unwrap to the useful message. */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    ProblemDetail unreadable(HttpMessageNotReadableException e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof IllegalArgumentException iae) {
                return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, iae.getMessage());
            }
        }
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Malformed request body");
    }

    @ExceptionHandler(NoSuchElementException.class)
    ProblemDetail notFound(NoSuchElementException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    /** Kafka Connect said no (or is down). 404/409 pass through; everything else is a bad gateway. */
    @ExceptionHandler(KafkaConnectException.class)
    ProblemDetail connect(KafkaConnectException e) {
        HttpStatus status = (e.status() == 404 || e.status() == 409) ? HttpStatus.valueOf(e.status()) : HttpStatus.BAD_GATEWAY;
        return ProblemDetail.forStatusAndDetail(status, "Kafka Connect: " + e.getMessage());
    }

    /** A query failed; the exception carries the status derived from the database's SQLSTATE. */
    @ExceptionHandler(QueryException.class)
    ProblemDetail query(QueryException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.valueOf(e.status()), e.getMessage());
    }
}
