package io.datamesh.connector;

import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * A database DataMesh should capture changes from.
 *
 * <p>Note what is <b>not</b> here: the password. {@code passwordEnvVar} names an environment
 * variable on the Kafka Connect workers. The connector config sent to Connect contains only the
 * reference {@code ${env:NAME}}, resolved inside Connect by Kafka's {@code EnvVarConfigProvider},
 * so secrets never travel through our API, the Connect REST API, or Kafka's config topic.
 *
 * @param id lowercase identifier; becomes the Kafka topic prefix, the Connect connector name suffix
 *     and (for PostgreSQL) the replication slot suffix, so it must satisfy the strictest of those
 *     rules (slot names allow only lowercase letters, digits and underscores)
 * @param tables qualified names: {@code schema.table} for PostgreSQL, {@code database.table} for MySQL
 */
public record SourceDefinition(
        String id,
        SourceType type,
        String host,
        int port,
        String database,
        String username,
        String passwordEnvVar,
        List<String> tables) {

    private static final Pattern ID = Pattern.compile("^[a-z][a-z0-9_]{1,30}$");
    private static final Pattern ENV_VAR = Pattern.compile("^[A-Z][A-Z0-9_]*$");
    private static final Pattern QUALIFIED_TABLE = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*\\.[A-Za-z_][A-Za-z0-9_]*$");

    public SourceDefinition {
        requireValidId(id);
        Objects.requireNonNull(type, "type");
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("host is required");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port must be 1..65535 but was " + port);
        }
        if (database == null || database.isBlank()) {
            throw new IllegalArgumentException("database is required");
        }
        if (username == null || username.isBlank()) {
            throw new IllegalArgumentException("username is required");
        }
        if (passwordEnvVar == null || !ENV_VAR.matcher(passwordEnvVar).matches()) {
            throw new IllegalArgumentException(
                    "passwordEnvVar must be the NAME of an environment variable on the Connect workers "
                            + "(e.g. DM_PG_PASSWORD), never the password itself");
        }
        if (tables == null || tables.isEmpty()) {
            throw new IllegalArgumentException("at least one table is required");
        }
        for (String t : tables) {
            if (t == null || !QUALIFIED_TABLE.matcher(t).matches()) {
                throw new IllegalArgumentException("table must be qualified as 'schema.table' but was: " + t);
            }
            if (type == SourceType.MYSQL && !t.startsWith(database + ".")) {
                throw new IllegalArgumentException(
                        "MySQL table '" + t + "' must belong to database '" + database + "'");
            }
        }
        tables = List.copyOf(tables);
    }

    /** Also used to vet ids arriving in URL paths before they are used to build Connect REST calls. */
    public static String requireValidId(String id) {
        if (id == null || !ID.matcher(id).matches()) {
            throw new IllegalArgumentException(
                    "id must match [a-z][a-z0-9_]{1,30} (lowercase letters, digits, underscore) but was: " + id);
        }
        return id;
    }

    /** Name of the Kafka Connect connector that implements this source. */
    public String connectorName() {
        return CONNECTOR_PREFIX + id;
    }

    public static final String CONNECTOR_PREFIX = "dm-";

    /** Inverse of {@link #connectorName()}; null if the connector is not managed by DataMesh. */
    public static String idFromConnectorName(String connectorName) {
        return connectorName != null && connectorName.startsWith(CONNECTOR_PREFIX)
                ? connectorName.substring(CONNECTOR_PREFIX.length())
                : null;
    }
}
