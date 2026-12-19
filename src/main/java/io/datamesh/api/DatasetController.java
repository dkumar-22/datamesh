package io.datamesh.api;

import io.datamesh.catalog.DatasetCatalogSql;
import io.datamesh.sink.StoreException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Lists materialised datasets with schema version, sync phase and time since the last applied change. */
@RestController
@RequestMapping("/api/datasets")
public class DatasetController {

    /**
     * @param secondsSinceLastChange null until the first progress flush. Age of the last applied change,
     *     NOT replication lag (a quiet source is old but current); see {@link DatasetCatalogSql}.
     * @param pendingDrift reason a breaking schema change is being held, or null
     */
    public record DatasetView(String datasetId, String sourceId, String sourceTable, String state,
            Integer schemaVersion, String phase, long eventsApplied, Long secondsSinceLastChange,
            String pendingDrift) {}

    private final DataSource dataSource;

    public DatasetController(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @GetMapping
    public List<DatasetView> list() {
        try (Connection c = dataSource.getConnection();
                PreparedStatement ps = c.prepareStatement(DatasetCatalogSql.LIST);
                ResultSet rs = ps.executeQuery()) {
            List<DatasetView> out = new ArrayList<>();
            while (rs.next()) {
                int version = rs.getInt(5);
                Integer schemaVersion = rs.wasNull() ? null : version;
                long seconds = rs.getLong(8);
                Long since = rs.wasNull() ? null : seconds;
                out.add(new DatasetView(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
                        schemaVersion, rs.getString(6), rs.getLong(7), since, rs.getString(9)));
            }
            return out;
        } catch (SQLException e) {
            throw new StoreException("Listing datasets failed", e);
        }
    }
}
