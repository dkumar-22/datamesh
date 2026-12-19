package io.datamesh.catalog;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;

/**
 * Derives the dataset id (and therefore the materialised table name) for a captured table.
 *
 * <p>{@code pg_crm} + {@code public.customers} gives {@code pg_crm__public__customers}. The double
 * underscore keeps {@code a_b.c} and {@code a.b_c} from colliding. PostgreSQL truncates identifiers
 * at 63 bytes, so longer names are shortened deterministically with a hash suffix instead of letting
 * two long names silently collapse to the same table.
 */
public final class DatasetNaming {

    private static final int MAX = 63;

    private DatasetNaming() {}

    public static String datasetId(String sourceId, String qualifiedTable) {
        String[] parts = qualifiedTable.split("\\.", -1);
        if (parts.length != 2) {
            throw new IllegalArgumentException("Expected schema.table but was: " + qualifiedTable);
        }
        String raw = (sourceId + "__" + parts[0] + "__" + parts[1])
                .toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9_]", "_");
        if (raw.length() <= MAX) {
            return Identifiers.requireDatasetId(raw);
        }
        return Identifiers.requireDatasetId(raw.substring(0, MAX - 9) + "_" + sha256Hex(raw).substring(0, 8));
    }

    private static String sha256Hex(String s) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (byte b : d) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
