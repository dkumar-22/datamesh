# ADR-003: At-least-once delivery plus idempotent conditional writes ordered by log position

**Status:** Accepted

## Context

Between a source database and our stored copy there are several places where an event can be delivered
twice: Debezium re-emitting after a restart, a consumer crashing after applying but before committing its
offset, a rebalance, an operator replaying history. Meanwhile events must never be lost.

The three delivery guarantees:

- **At-most-once:** commit before processing. A crash loses events. Unacceptable.
- **At-least-once:** process before committing. A crash causes duplicates. Acceptable *if* applying is idempotent.
- **Exactly-once:** Kafka's transactions give this only between Kafka topics. Once a write leaves Kafka for an
  external store, exactly-once needs the store's cooperation.

## Decision

Deliver **at-least-once** and make the sink **idempotent** with a *conditional write*: store a row's new
state only if the event's **log position** is strictly greater than the position already stored.

- **Ordering is by log position** (PostgreSQL LSN; MySQL binlog file sequence, offset, row index), never by
  timestamps, because clocks skew and two changes can share a millisecond.
- **Deletes are kept as tombstones** carrying their position, so a late duplicate of an older update cannot
  resurrect a deleted row.
- The same rule gives three outcomes: `APPLIED` (newer), `DUPLICATE` (same position), `STALE` (older).
  All three are counted as metrics.
- Kafka offsets are committed **after** the write (`enable.auto.commit=false`, container commits after the
  listener returns).

Why this is correct: per row, the result is "the event with the maximum position seen". Maximum over a
totally ordered set is idempotent, commutative and associative, so redelivery, replay and reordering cannot
change the final value. `IdempotentApplierTest` checks this property with 400 events replayed twice, with
random extra duplicates, in random order.

## Consequences

- Replay and recovery are cheap and safe: rewind offsets and re-read.
- In a database sink the rule is a single statement:
  `INSERT ... ON CONFLICT (row_id) DO UPDATE ... WHERE EXCLUDED.position > target.position`. The
  PostgreSQL sink implements it.
- The sink stores one extra value (the position) per row, plus tombstones, which need eventual cleanup.
- **Limits:** positions are only comparable *within one source's log lineage*. Re-creating a PostgreSQL
  replication slot, restoring a source from backup, or a MySQL failover to a server with a different
  binlog lineage resets or changes the sequence, and the sink must be re-snapshotted rather than trusted.
- Cross-row and cross-table atomicity is not preserved: two rows changed in one source transaction may
  become visible in our copy at slightly different moments.
