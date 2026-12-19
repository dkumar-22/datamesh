# ADR-008: A small fragment coordinator, used for reconciliation

**Status:** Accepted. Narrower than the original plan for distributed query execution.

## Context

The original plan was a distributed query executor. Without Calcite there is no distributed plan to execute,
so building one would be speculative. The system does have a real need for parallel, failure-prone work:
proving that the copy equals the source. CDC is trusted to be correct, and nothing else checks it.

## Decision

- `Coordinator` runs N numbered fragments over a list of `Worker`s with: a bound on in-flight fragments
  (backpressure), per-attempt timeouts, retries with exponential backoff on a worker that has not yet failed
  that fragment, quarantine of a worker after consecutive failures, cooperative cancellation that keeps
  partial results, and no retry for `NonRetryableException`.
- Workers run in-process on virtual threads behind the `Worker` interface, which is where a remote worker
  would plug in.
- `Reconciler` hashes keys into buckets and compares an order-independent digest (count and XOR of row hashes)
  of source and sink per bucket, as fragments. Only buckets that differ are read row by row, to list
  missing, extra and changed keys (capped).
- A bucket that cannot be read makes the report INCOMPLETE. It is never reported CLEAN.
- Both sides run one canonical query (`ReconcileSql`): key `a=1,b=2` sorted by name, and content as `jsonb_build_object` of column text values. The bucket is the first 32 bits of `md5(key)` modulo N, computed in SQL on both sides and mirrored in Java, so two different databases agree. `JdbcRowSource` streams a bucket inside a read-only transaction. `POST /api/reconcile` runs it on demand against a read login configured per upstream.

## Consequences

- Fully unit-tested with injected failures, no network or database needed. The suite was repeated to check
  for flakiness.
- Fragments must be idempotent: a timed-out attempt may still run briefly when its retry starts.
- Comparing live data races with in-flight changes, so a diverged bucket should be re-checked after a delay.
- Only PostgreSQL upstreams are supported, and only text, integer, numeric and boolean columns are compared, because those have the same text form upstream and in the sink. Timestamps, floats, bytes and JSON are encoded by Debezium differently, so a difference confined to them is not detected. Tombstoned rows are ignored on the sink side.
- Verified: the SQL ran on PostgreSQL 16 (equal data, injected divergence, composite keys, awkward strings, bucket agreement with Java). The JDBC classes and Spring wiring are tested with fakes or compile-checked only.
- Not built: a schedule, MySQL upstreams, and a network transport for remote workers.
- This is deliberately not a general distributed engine. Adding one without a query planner would be
  over-engineering.
