package io.datamesh.api;

import io.datamesh.query.QueryResult;
import io.datamesh.query.QueryService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Ad-hoc read-only SQL over the typed views. See {@link QueryService} for how it is made safe.
 *
 * <p>SECURITY: this endpoint is unauthenticated like the rest of the API (documented gap). Even with
 * authentication added, treat the database role as the boundary, not this controller.
 */
@RestController
@RequestMapping("/api/query")
public class QueryController {

    public record QueryRequest(String sql, Integer maxRows) {}

    private final QueryService queries;

    public QueryController(QueryService queries) {
        this.queries = queries;
    }

    @PostMapping
    public QueryResult run(@RequestBody QueryRequest request) {
        return queries.execute(request.sql(), request.maxRows());
    }
}
