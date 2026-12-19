package io.datamesh.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.datamesh.query.QueryLimits;
import io.datamesh.query.QueryService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The query API's own connection pool, logging in as the read-only role.
 *
 * <p>The pool is created inside the factory method and is deliberately NOT exposed as a
 * {@code DataSource} bean: a second DataSource bean would make Spring Boot back off from creating the
 * application's own sink DataSource. {@link QueryService} owns the pool and closes it on shutdown.
 */
@Configuration
public class QueryConfig {

    @Bean
    QueryService queryService(DataMeshProperties props) {
        DataMeshProperties.Query q = props.query();
        HikariConfig hc = new HikariConfig();
        hc.setPoolName("datamesh-query");
        hc.setJdbcUrl(q.url());
        hc.setUsername(q.username());
        hc.setPassword(q.password());
        hc.setMaximumPoolSize(5);          // ad-hoc queries must not starve the ingest path
        hc.setConnectionTimeout(5_000);
        hc.setReadOnly(true);
        return new QueryService(new HikariDataSource(hc),
                new QueryLimits(q.defaultMaxRows(), q.hardMaxRows(), q.timeoutSeconds(), q.maxSqlLength()));
    }
}
