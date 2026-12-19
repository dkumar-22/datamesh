package io.datamesh.connector;

public enum SourceType {
    POSTGRES("io.debezium.connector.postgresql.PostgresConnector"),
    MYSQL("io.debezium.connector.mysql.MySqlConnector");

    private final String connectorClass;

    SourceType(String connectorClass) {
        this.connectorClass = connectorClass;
    }

    public String connectorClass() {
        return connectorClass;
    }
}
