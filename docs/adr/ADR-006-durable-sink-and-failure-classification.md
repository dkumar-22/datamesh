# ADR-006: Durable PostgreSQL sink, schema policy, and separating bad data from outages

**Status:** Accepted. Supersedes point 2 of the failure policy in ADR-005.

## Context

Milestone 1 applied changes to an in-memory store, so a restart lost state and forced a replay from the
start of every topic. A durable store brings three new problems.

1. **Schema.** Source tables change. A typed target table breaks on a dropped column or a narrowing type
   change, and altering it in place can lock or fail under load.
2. **Failure kinds.** A bad row fails forever; a broken database fails every row. ADR-005 retried a fixed
   number of times and then dead-lettered, which would throw away good data during any outage longer than
   the retry window.
3. **Progress visibility.** Operators need to know whether a dataset is still snapshotting or streaming, and
   how fresh it is, without that information affecting correctness.

## Decision

**Store raw state as JSONB, expose typed views.** `dm_raw."<dataset>"` holds one row per key with the latest
JSON image, a `deleted` flag and the log position. `dm."<dataset>"` is a view that projects typed columns and
hides tombstones. Applying an event never depends on the current schema.

**Conditional upsert.** `INSERT ... ON CONFLICT DO UPDATE ... WHERE (EXCLUDED.pos) > (stored pos)`, comparing
the position as a row value. One atomic statement gives APPLIED, DUPLICATE or STALE.

**Schema policy.** Additive and widening changes are registered as a new schema version and the view is
rebuilt (drop and create in one transaction under a per-dataset advisory lock, because a view cannot change a
column type in place). Removals and incompatible narrowing are held as pending drift and the dataset is
flagged, while raw data keeps flowing. Unknown types fall back to text.

**Failure classification.** `FailureClassifier` splits failures into data and infrastructure. SQLSTATE
classes 22 and 23 and illegal arguments are data. Connection, resource, operator-intervention and system
classes, store and catalog exceptions, and connect or timeout errors are infrastructure. Unknown defaults to
infrastructure. The error handler retries infrastructure failures indefinitely (1 s doubling to 30 s) without
committing offsets; data failures go straight to the DLQ pointer.

**Checkpoints are informational.** Per-dataset progress is flushed as deltas that SQL adds to the stored
total, so a restart cannot reset counts. Correctness never reads them.

## Consequences

- Restart is cheap: no replay is needed, and `replay-on-start` is off.
- Schema changes never corrupt stored data; the cost is that breaking changes need a human decision
  (`acceptDrift`) before the view reflects them.
- JSONB is larger and slower to scan than typed columns. Acceptable for this scale; partitioning or a typed
  materialisation is the next step.
- Defaulting unknown errors to infrastructure can make a novel data bug stall a partition instead of reaching
  the DLQ. That is deliberate (waiting costs time, dead-lettering can cost data) and is visible as growing
  consumer lag, which is alerted on.
- During an outage nothing is lost only while Kafka retention exceeds the outage.
- Verified by executing the SQL on PostgreSQL 16 and unit-testing the classifier. The JDBC repositories and
  the consumer wiring are compile-checked only.
