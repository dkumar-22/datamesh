# ADR-005: Compacted state topics, and how the consumer handles bad records

**Status:** Accepted

## Context

**Topic retention.** Change topics could use time-based deletion (keep 7 days) or log compaction (keep the
latest record per key). With deletion, anyone who rebuilds state by reading from the start silently misses
every row that has not changed in the last 7 days. With compaction, Kafka retains at least the latest event
per key indefinitely.

**Bad records.** A consumer meets three kinds of failure: undecodable bytes, a decodable but malformed event
(for example a table without a primary key), and a transient failure of the sink. Treating them identically
either blocks a partition forever on one poison record or skips real data after a short outage.

## Decision

**Compaction** (`cleanup.policy=compact`) on all change topics. They represent *current state per key*, so
the latest event per key is exactly what must be kept.

**Failure policy** in the consumer:

1. Undecodable or malformed data: **not retried** (retrying cannot help). Write a **pointer** (topic,
   partition, offset, error) to the DLQ topic `datamesh-cdc-dlq` and continue.
2. Transient failures: retry with exponential backoff (0.5 s doubling to 10 s, 5 retries), then DLQ.
3. If the DLQ write itself fails: **do not skip**. The container re-seeks and redelivers, so a failed DLQ
   write cannot cause silent loss.
4. The DLQ stores pointers, not payload copies: payloads are Avro bound to registry schemas and already
   durable in the source topic.

Skipping a poison record is acceptable here because the sink stores *state*: the next event for the same
key carries a full row image and supersedes the skipped one. This would **not** be acceptable for an audit
log or event-sourcing consumer, which must stop and alert instead.

## Consequences

- Full rebuild from the start of the topic is always possible, which is what lets the Milestone 1 volatile
  store recover and lets new consumers bootstrap.
- Intermediate history is gone (no "what did this row look like on Tuesday"). If that is needed, add a
  second, time-retained topic or sink to a data lake.
- A consumer that is offline longer than `delete.retention.ms` (24 h by default) can miss a *delete*, because
  the tombstone is eventually purged. Such a consumer must rebuild from scratch.
- Pointers can dangle: compaction may remove the record at a dead-lettered offset once a newer event for that
  key exists. Alert on any DLQ entry and inspect it promptly.
- **Known gap (Milestone 2):** an outage of a *durable* sink longer than the retry window would dead-letter
  every record. Infrastructure failures must instead pause consumption (circuit breaker) while only data
  failures go to the DLQ. The in-memory Milestone 1 store cannot fail transiently, so this is not yet exercised.
- A DLQ entry is a **data-divergence alarm**, not an informational log line.
