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

## Consequences

- Fully unit-tested with injected failures, no network or database needed. The suite was repeated to check
  for flakiness.
- Fragments must be idempotent: a timed-out attempt may still run briefly when its retry starts.
- Comparing live data races with in-flight changes, so a diverged bucket should be re-checked after a delay.
- Not built: JDBC row sources, a schedule, and a network transport for remote workers. Comparing source rows
  with sink JSON also requires one canonical representation for both sides (timestamps, decimals, bytes).
- This is deliberately not a general distributed engine. Adding one without a query planner would be
  over-engineering.
