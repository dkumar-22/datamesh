package io.datamesh.query;

import java.util.List;

/** Result of one query. {@code truncated} is true when more rows existed than the row cap allowed. */
public record QueryResult(List<String> columns, List<List<Object>> rows, boolean truncated, long elapsedMs) {}
