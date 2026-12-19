package io.datamesh.config;

import io.datamesh.catalog.CatalogRepository;
import io.datamesh.catalog.DatasetManager;
import io.datamesh.catalog.PostgresCatalogRepository;
import io.datamesh.cdc.StateStore;
import io.datamesh.sink.PostgresStateStore;
import io.datamesh.sync.CheckpointTracker;
import javax.sql.DataSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The durable sink: PostgreSQL holds the materialised rows and the metadata catalog. The volatile
 * {@code InMemoryStateStore} remains in the codebase as the reference implementation used by unit tests.
 */
@Configuration
public class SinkConfig {

    @Bean
    StateStore stateStore(DataSource dataSource) {
        return new PostgresStateStore(dataSource);
    }

    @Bean
    CatalogRepository catalogRepository(DataSource dataSource) {
        return new PostgresCatalogRepository(dataSource);
    }

    @Bean
    DatasetManager datasetManager(CatalogRepository catalog) {
        return new DatasetManager(catalog);
    }

    @Bean
    CheckpointTracker checkpointTracker() {
        return new CheckpointTracker();
    }
}
