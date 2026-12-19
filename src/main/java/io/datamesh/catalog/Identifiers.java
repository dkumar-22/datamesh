package io.datamesh.catalog;

import java.util.regex.Pattern;

/**
 * The only place SQL identifiers and literals are built from outside strings.
 *
 * <p>Dataset and column names ultimately come from source database metadata, so every one is
 * validated against a strict alphabet <b>and</b> quoted. Validation keeps names portable; quoting makes
 * injection structurally impossible even if validation were relaxed later.
 */
public final class Identifiers {

    private static final Pattern DATASET = Pattern.compile("^[a-z][a-z0-9_]{0,62}$");
    private static final Pattern COLUMN = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]{0,62}$");

    private Identifiers() {}

    public static String requireDatasetId(String id) {
        if (id == null || !DATASET.matcher(id).matches()) {
            throw new IllegalArgumentException("Invalid dataset id: " + id);
        }
        return id;
    }

    public static String requireColumn(String name) {
        if (name == null || !COLUMN.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid column name: " + name);
        }
        return name;
    }

    /** Double-quote an identifier, doubling any embedded quote. */
    public static String quote(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    /** Single-quote a string literal, doubling any embedded quote. */
    public static String literal(String value) {
        return "'" + value.replace("'", "''") + "'";
    }
}
