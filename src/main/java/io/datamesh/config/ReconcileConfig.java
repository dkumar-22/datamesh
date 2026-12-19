package io.datamesh.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.datamesh.catalog.CatalogRepository;
import io.datamesh.distrib.JobConfig;
import io.datamesh.reconcile.ReconcileService;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Builds the reconciliation service. Upstream pools are created on first use, one per configured source,
 * with a read-only login whose password comes from an environment variable.
 */
@Configuration
public class ReconcileConfig {

    @Bean(destroyMethod = "close")
    SourcePools sourcePools(DataMeshProperties props) {
        return new SourcePools(props.reconcile().sources());
    }

    @Bean
    ReconcileService reconcileService(DataMeshProperties props, CatalogRepository catalog, DataSource sinkDataSource,
            SourcePools pools) {
        DataMeshProperties.Reconcile r = props.reconcile();
        JobConfig job = new JobConfig(r.maxInFlight(), r.maxAttempts(), Duration.ofSeconds(r.fragmentTimeoutSeconds()),
                Duration.ofMillis(200), 3);
        return new ReconcileService(catalog, sinkDataSource, pools::get, job, r.workers(), r.defaultBuckets(),
                r.maxBuckets(), r.queryTimeoutSeconds());
    }

    /** Lazily created, read-only pools per upstream. Closed with the application context. */
    static final class SourcePools implements AutoCloseable {

        private final Map<String, DataMeshProperties.SourceDb> configured;
        private final Map<String, HikariDataSource> pools = new ConcurrentHashMap<>();

        SourcePools(Map<String, DataMeshProperties.SourceDb> configured) {
            this.configured = configured == null ? Map.of() : configured;
        }

        DataSource get(String sourceId) {
            DataMeshProperties.SourceDb db = configured.get(sourceId);
            if (db == null) {
                throw new IllegalArgumentException("No reconcile login configured for source '" + sourceId
                        + "' (datamesh.reconcile.sources." + sourceId + ")");
            }
            return pools.computeIfAbsent(sourceId, id -> {
                String password = System.getenv(db.passwordEnvVar());
                if (password == null) {
                    throw new IllegalArgumentException("Environment variable " + db.passwordEnvVar() + " is not set");
                }
                HikariConfig hc = new HikariConfig();
                hc.setPoolName("datamesh-reconcile-" + id);
                hc.setJdbcUrl(db.url());
                hc.setUsername(db.username());
                hc.setPassword(password);
                hc.setMaximumPoolSize(4);
                hc.setConnectionTimeout(5_000);
                hc.setReadOnly(true);
                return new HikariDataSource(hc);
            });
        }

        @Override
        public void close() {
            pools.values().forEach(HikariDataSource::close);
        }
    }
}
