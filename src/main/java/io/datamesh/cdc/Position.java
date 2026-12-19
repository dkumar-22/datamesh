package io.datamesh.cdc;

/**
 * A totally ordered position in a source database's change log.
 *
 * <p>This is the single most important idea in the sink: <b>ordering is decided by log position,
 * never by wall-clock timestamps</b> (clocks skew, and two changes can share a millisecond).
 *
 * <ul>
 *   <li>PostgreSQL: the WAL LSN, a single 64-bit number.
 *   <li>MySQL: binlog file sequence number, then offset within the file, then the row index within
 *       a multi-row event.
 * </ul>
 */
public record Position(long major, long minor, long tiebreak) implements Comparable<Position> {

    public Position {
        if (major < 0 || minor < 0 || tiebreak < 0) {
            throw new IllegalArgumentException(
                    "Position components must be >= 0 but were " + major + "/" + minor + "/" + tiebreak);
        }
    }

    public static Position postgres(long lsn) {
        return new Position(lsn, 0, 0);
    }

    public static Position mysql(String binlogFile, long pos, long row) {
        return new Position(binlogSequence(binlogFile), pos, row);
    }

    /** "mysql-bin.000042" -> 42. The numeric suffix grows monotonically across binlog rotations. */
    static long binlogSequence(String file) {
        int dot = file == null ? -1 : file.lastIndexOf('.');
        if (dot < 0 || dot == file.length() - 1) {
            throw new IllegalArgumentException("Not a binlog file name: " + file);
        }
        try {
            return Long.parseLong(file.substring(dot + 1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Not a binlog file name: " + file, e);
        }
    }

    @Override
    public int compareTo(Position other) {
        int c = Long.compare(major, other.major);
        if (c != 0) {
            return c;
        }
        c = Long.compare(minor, other.minor);
        if (c != 0) {
            return c;
        }
        return Long.compare(tiebreak, other.tiebreak);
    }

    public boolean isAfter(Position other) {
        return compareTo(other) > 0;
    }
}
