package io.datamesh.reconcile;

import io.datamesh.catalog.ColumnDef;
import io.datamesh.catalog.Identifiers;
import io.datamesh.catalog.SchemaVersion;
import io.datamesh.catalog.SqlType;
import io.datamesh.sink.DatasetSql;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * SQL for reading the same canonical (key, content) pairs from the upstream PostgreSQL table and from the
 * sink's raw table, so the two can be digested and compared.
 *
 * <p><b>Canonical form.</b> Key: {@code a=1,b=x} with columns sorted by name, identical to what the consumer
 * stores in {@code row_key}. Content: {@code jsonb_build_object(col, text_of_value, ...)::text} over the
 * <em>comparable</em> columns. Both sides build the same jsonb from text values, so equal values give equal
 * strings and NULL stays distinct from the text 'NULL'.
 *
 * <p><b>Limits, deliberately.</b> Only types whose text form is the same upstream and in the sink are
 * compared: text, integers, numeric (Debezium emits it as an exact string) and boolean. Timestamps, floats,
 * bytes and JSON are not compared in content, because their sink form is Debezium's encoding rather than the
 * source's text. A divergence confined to those columns is not detected. Keys of those types are also
 * unsupported. Only PostgreSQL sources are supported.
 */
public final class ReconcileSql {

    private static final Set<SqlType> COMPARABLE = EnumSet.of(
            SqlType.TEXT, SqlType.INTEGER, SqlType.BIGINT, SqlType.NUMERIC, SqlType.BOOLEAN);

    private ReconcileSql() {}

    /** Names of columns whose content is compared, sorted. */
    public static List<String> comparableColumns(SchemaVersion schema) {
        return schema.columns().stream()
                .filter(c -> COMPARABLE.contains(c.type()))
                .map(ColumnDef::name)
                .sorted(Comparator.naturalOrder())
                .toList();
    }

    /** Bucket of a text key expression. Parameter placeholder {@code ?} is the bucket count. */
    static String bucketExpr(String keyExpr) {
        return "((('x' || substr(md5(" + keyExpr + "), 1, 8))::bit(32)::bigint) % ?)";
    }

    /** Upstream: parameters 1 = bucket count, 2 = bucket. Columns: key, content. */
    public static String sourceRows(String qualifiedTable, List<String> keyColumns, List<String> contentColumns) {
        if (keyColumns.isEmpty()) {
            throw new IllegalArgumentException("a table needs a primary key to be reconciled");
        }
        String table = quoteQualified(qualifiedTable);
        String key = keyExpr(keyColumns);
        String content = contentExpr(contentColumns, c -> Identifiers.quote(c) + "::text");
        return "SELECT k, c FROM (SELECT " + key + " AS k, " + content + " AS c FROM " + table + ") s "
                + "WHERE " + bucketExpr("k") + " = ?";
    }

    /** Sink: parameters 1 = bucket count, 2 = bucket. Columns: key, content. Tombstones are excluded. */
    public static String sinkRows(String datasetId, List<String> contentColumns) {
        String content = contentExpr(contentColumns, c -> "data->>" + Identifiers.literal(c));
        return "SELECT k, c FROM (SELECT row_key AS k, " + content + " AS c FROM " + DatasetSql.rawTable(datasetId)
                + " WHERE NOT deleted) s WHERE " + bucketExpr("k") + " = ?";
    }

    /** Primary-key column names of a table. Parameter 1 = qualified table name. */
    public static String primaryKeyColumns() {
        return "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid "
                + "AND a.attnum = ANY (i.indkey) WHERE i.indrelid = ?::regclass AND i.indisprimary "
                + "ORDER BY a.attname";
    }

    static String keyExpr(List<String> keyColumns) {
        return "concat_ws(',', " + keyColumns.stream().sorted()
                .map(c -> Identifiers.literal(c + "=") + " || " + Identifiers.quote(c) + "::text")
                .collect(Collectors.joining(", ")) + ")";
    }

    private static String contentExpr(List<String> columns, java.util.function.Function<String, String> valueOf) {
        if (columns.isEmpty()) {
            return "'{}'";
        }
        return "jsonb_build_object(" + columns.stream().sorted()
                .map(c -> Identifiers.literal(c) + ", " + valueOf.apply(c))
                .collect(Collectors.joining(", ")) + ")::text";
    }

    private static String quoteQualified(String qualified) {
        int dot = qualified.indexOf('.');
        if (dot < 1 || dot != qualified.lastIndexOf('.')) {
            throw new IllegalArgumentException("Expected schema.table but was: " + qualified);
        }
        return Identifiers.quote(qualified.substring(0, dot)) + "." + Identifiers.quote(qualified.substring(dot + 1));
    }
}
