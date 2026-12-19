package io.datamesh.cdc;

/** Result of trying to apply one change event to the sink. */
public enum WriteOutcome {
    /** The event was newer than what we had; state changed. */
    APPLIED,
    /** Exactly this position was already applied (at-least-once redelivery). Safe to ignore. */
    DUPLICATE,
    /** A newer position was already applied (out-of-order or replay of old data). Safe to ignore. */
    STALE
}
