# Failure modes, handling, and what "industry standard" means here

**How to read this.** Every distributed system fails. The question interviewers ask is not "does it fail"
but "*what happens when X fails, how do you know, and how does it recover without losing or corrupting data*".
Each row answers that, then says honestly what this demo does **not** cover.

Legend for the *Status* column: **Built** = implemented in this repo. **Config** = handled by
configuration of a standard component. **Planned** = known gap with a milestone. **Doc** = operational
procedure, not code.

The SQL and core logic behind these rows were executed in tests (see [PRODUCT-GUIDE.md](PRODUCT-GUIDE.md),
section 11). The full stack has not been run end to end yet. Section 7 lists drills to run and record.
Only claim what you have observed.

---

## 1. Source database

| # | Failure | What happens | Handling | Status | Production hardening / residual risk |
|---|---|---|---|---|---|
| S1 | **Connector stopped for a long time** (PostgreSQL) | The replication slot makes Postgres keep all WAL since the slot's position. Disk fills; the *source* database can crash. This is the most common real CDC incident. | `max_slot_wal_keep_size=2GB` caps retained WAL: the slot is invalidated instead of filling the disk. The connector then fails and needs a re-snapshot. | Config | Alert on slot lag in bytes (`pg_replication_slots`, `wal_status`) well before the cap. Runbook: drop the slot, re-register to re-snapshot. **Residual:** a re-snapshot of a large table is expensive. |
| S2 | **Captured tables idle, rest of the database busy** | The slot's position does not advance if no captured change arrives, so WAL from *other* tables is retained. | `heartbeat.interval.ms=10000` makes the connector emit heartbeats and acknowledge progress. | Built | For databases with long idle stretches also configure a heartbeat action query that writes to a small heartbeat table. |
| S3 | **MySQL binlog purged before the connector read it** | The connector cannot resume; it fails with a missing-binlog error. | Binlog retention is 7 days in the demo. Recovery is a fresh snapshot. | Config / Doc | Retention must exceed the longest tolerated connector outage. Alert on connector downtime well before retention. |
| S4 | **Source failover** | MySQL: GTIDs let a connector resume on another server, if it has the same GTID history. PostgreSQL: logical slots historically live only on the primary and are lost on failover. | Not handled in M1. | Planned | PostgreSQL 17 added the ability to synchronise logical slots to standbys: verify for your version. Otherwise plan a re-snapshot, and remember positions from a different log lineage must not be compared (ADR-003). |
| S5 | **Schema change on the source** | Added nullable column: events simply gain a field. Dropped or renamed column: schema becomes incompatible. | Debezium follows the change. The registry rejects incompatible schemas *if* a compatibility rule is set (`scripts/demo.sh registry-rule`). | Config | **The rule is not on by default.** Without it, an incompatible change is accepted and fails downstream instead. Use expand-then-contract migrations: add, dual-write, migrate readers, remove. |
| S6 | **Table without a primary key** | Events have no key: per-row ordering is impossible. | `EnvelopeMapper` rejects the event; it is dead-lettered. | Built | Add a PK, or set `message.key.columns`. |
| S7 | **TRUNCATE** | MySQL: TRUNCATE is DDL, not a row event. PostgreSQL: truncate events are typically skipped by default. The copy keeps rows the source no longer has. | If a truncate event ever arrives, the mapper **throws** rather than ignoring it. | Planned | Detect via row-count reconciliation job; remedy is re-snapshot (Debezium signalling can trigger one). |
| S8 | **Snapshot hurts the source** | Reading every row (and MySQL's brief lock) adds load. | `snapshot.locking.mode=minimal`. | Config | Take snapshots from a read replica; throttle; run off-peak. |

## 2. Kafka Connect and Debezium

| # | Failure | What happens | Handling | Status | Production hardening / residual risk |
|---|---|---|---|---|---|
| C1 | **Worker crashes or is restarted** | The connector resumes from its last committed source offset. Events emitted since that commit are **emitted again**. | Duplicates are expected; the sink's conditional write makes them harmless (`DUPLICATE` metric). | Built | Run 3 or more workers: Connect reassigns tasks to survivors. **Residual:** the demo has one worker, so it is a SPOF. |
| C2 | **A task goes FAILED** (network blip, bad credential, registry down) | Connect does **not** restart failed tasks on its own: the task stays FAILED. | `ConnectorWatchdog` calls restart (failed tasks only) with exponential backoff, at most 5 attempts, and resets the budget only after 5 stable minutes. Then it raises a metric and an error log. | Built (logic tested; not run against Connect) | Page on `datamesh_connector_restart_exhausted_total`. Without the attempt cap a permanently broken connector would hammer the database forever. |
| C3 | **Schema registry unavailable** | Connectors cannot register or look up schemas, so tasks fail and capture pauses. Consumers keep decoding ids they have already cached but fail on new ones. | Watchdog restarts the connector after recovery. The source log retains the data, so capture catches up. | Built / Config | Run the registry with replicas on KafkaSQL storage. |
| C4 | **Registry loses its data** | Messages reference schema ids that no longer resolve: they cannot be decoded. | Registry uses **KafkaSQL** storage so schemas survive restarts (the in-memory mode does not). | Config | Back up the registry topic; protect it with ACLs. |
| C5 | **Snapshot interrupted** | Debezium restarts the snapshot from the beginning. | Extra `r` events carry a later snapshot position and are applied normally. | Built | Very large tables benefit from incremental snapshots (Debezium signalling). |
| C6 | **Secret rotation** | Connector fails authentication after the database password changes. | Secrets are referenced by name, so rotation is: change the env var on the workers, restart them. | Config | Use a secrets-manager provider that supports rotation without restart. |
| C7 | **Connect REST API unreachable** | Our API returns **502** with the reason; the watchdog logs and skips that cycle. | Built | Health-check Connect and alert separately. |

## 3. Kafka

| # | Failure | What happens | Handling | Status | Production hardening / residual risk |
|---|---|---|---|---|---|
| K1 | **Broker down** | Producers (connector) and consumers stall or retry. No data is lost: the connector saves its position only after Kafka acknowledges, and the source still holds the log. | Retries; recovery on restart. | Config | 3 brokers, RF=3, `min.insync.replicas=2`, `acks=all`, unclean leader election off. **Residual:** single broker here, so an outage stops everything (but loses nothing). |
| K2 | **Disk full** | Broker stops accepting writes. | Compaction and bounded internal topics. | Doc | Disk alerts, tiered storage, capacity planning. |
| K3 | **Partition count changed after data exists** | Keys hash to different partitions, breaking the per-key ordering guarantee across old and new data. | The count is fixed at topic creation. | Doc | Never alter it in place: create a new topic and re-snapshot. |
| K4 | **Consumer offline longer than `delete.retention.ms`** (24 h default) | It can miss a *delete*, because the tombstone is eventually purged. | Documented in ADR-005. | Doc | Such a consumer must rebuild from scratch rather than resume. |
| K5 | **Rebalance** | Partitions move between consumers; in-flight records are redelivered. | At-least-once plus idempotent apply. | Built | Keep per-record work short so `max.poll.interval.ms` is not exceeded (that triggers rebalance storms). |

## 4. Consumer and sink

| # | Failure | What happens | Handling | Status | Production hardening / residual risk |
|---|---|---|---|---|---|
| D1 | **Crash after applying, before committing offset** | The batch is redelivered. | Duplicates counted as `DUPLICATE`; state unchanged. | Built | None needed: this is the point of the design. |
| D2 | **Out-of-order or replayed old event** | An older event arrives after a newer one. | Counted as `STALE`; ignored. | Built | Never use wall-clock time for this decision. |
| D3 | **Poison record (undecodable, malformed)** | Retrying can never succeed; left alone it would block the partition forever. | Not retried; a pointer goes to `datamesh-cdc-dlq`; processing continues. | Built | **Alert on any DLQ entry.** It means the copy may diverge. Pointers can dangle after compaction, so inspect promptly. |
| D4 | **DLQ write fails** | If we skipped anyway we would lose the record silently. | The error handler does **not** skip: the container redelivers. | Built | Monitor Kafka health. |
| D5 | **Sink or catalog unavailable** | Applying fails for every record. Dead-lettering would discard good data. | `FailureClassifier` marks it infrastructure: retry with backoff (1 s doubling to 30 s, unlimited), offsets not committed, so the backlog waits in Kafka. | Built (classifier unit-tested; the retry wiring is compile-checked only) | Alert on consumer lag. Retention must exceed the longest tolerated outage. |
| D6 | **App restart** | State is in the durable sink, so nothing is lost and no replay is needed. | `replay-on-start` is now `false`. Position comparison makes a replay harmless anyway. | Built (SQL verified on PostgreSQL 16) | A restored sink backup that is older than the Kafka offsets loses the gap: use a replay after any restore. |
| D7 | **Decimal columns** | Avro DECIMAL arrives as bytes. | Connector emits `decimal.handling.mode=string`, kept exact and typed as `numeric` in the view. | Built | None known. |

## 5. Control plane

| # | Failure | What happens | Handling | Status | Production hardening / residual risk |
|---|---|---|---|---|---|
| P1 | **Manager is down** | **Data keeps flowing.** Only registering and operating sources is unavailable. | The manager owns no state. | Built | Run 2 or more replicas (safe because it is stateless). |
| P2 | **Same source registered twice** | No duplicate connector. | Connect's `PUT .../config` is create-or-update. | Built | |
| P3 | **Bad input** | A password pasted into the secret field, a bad id, an unqualified table. | Rejected at construction with a precise 400. | Built (tested) | |
| P4 | **Unauthenticated admin endpoints** | Anyone who can reach the API can register sources or force a replay. | None. | **Planned** | Authn/authz on `/api/**`, network policy, audit log of admin actions. |
| P5 | **Deleting a source** | The connector disappears. The PostgreSQL **slot is not dropped**, so WAL is still retained. | Deliberate (never lose the resume point silently); documented in `SourceService.delete`. | Built | Operational step: a DBA drops the slot, or add an explicit "decommission" operation. |

---

## 6. Monitoring: the alerts that matter

If you remember one list for interviews, remember this one.

| Signal | Why | Where it comes from |
|---|---|---|
| Connector or task state not `RUNNING` for more than 2 minutes | Capture has stopped | Kafka Connect status API (our API: `GET /api/sources`) |
| **Replication slot lag (bytes) and `wal_status`** | Source disk risk | `pg_replication_slots` on PostgreSQL |
| Connector lag behind binlog tail | MySQL purge risk | Debezium JMX metrics |
| **Consumer lag** (records and seconds) | Copy is stale | Kafka consumer metrics, `datamesh.cdc.lag` timer |
| **Any DLQ entry** (`datamesh_cdc_dead_lettered_total`) | Possible divergence | App metric |
| `datamesh_connector_restart_exhausted_total` | A human is needed | App metric |
| Spike in `DUPLICATE` / `STALE` ratio | Replays, rebalances or upstream trouble | `datamesh_cdc_events_total{result=...}` |
| Under-replicated partitions, offline partitions | Broker health | Kafka |
| Registry health, schema registration failures | Capture will pause | Registry |
| Row-count / checksum reconciliation per table | The only detector for silent divergence (TRUNCATE, bugs) | `POST /api/reconcile` (PostgreSQL upstreams, on demand; not scheduled) |

Reconciliation matters because every mechanism above can fail in a way that looks healthy. Counting rows in
the source and the copy periodically is the independent check that catches what the others miss.

---

## 7. Failure drills

Run these, write down what you actually observed, and only then describe them as tested. Expected results
are what the design predicts. If reality differs, that is a finding, not a failure of the exercise.

Setup: `cp .env.example .env`, `scripts/demo.sh up`, `mvn spring-boot:run`, `scripts/demo.sh register`.

| Drill | Do | Expect | Record |
|---|---|---|---|
| **D-1 Connect crash** | Run `scripts/demo.sh changes` in a loop. `docker compose kill connect`, then `docker compose up -d connect`. | Capture resumes. No change missing. Some `duplicate` counts. | Row counts source vs. copy; duplicate count; time to recover. |
| **D-2 Consumer outage** | Stop the app. Run `changes`. Start the app. | Copy catches up; no loss. | Time to catch up; lag metric. |
| **D-3 Slot lag** | Pause the Postgres connector (`POST /api/sources/pg_crm/pause`), generate writes, run `SELECT slot_name, wal_status, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots;` | Retained WAL grows while paused; shrinks after resume. | Growth rate. Then set a tiny `max_slot_wal_keep_size` and observe invalidation. |
| **D-4 Poison record** | Produce garbage bytes to `pg_crm.public.customers` with `kafka-console-producer.sh`. | A pointer appears in `datamesh-cdc-dlq`; the consumer keeps going; later valid events still apply. | DLQ entry contents. |
| **D-5 Registry down** | `docker compose stop apicurio`, run `changes`, watch connector status, then start the registry. | Connector tasks fail; watchdog restarts with backoff; capture catches up afterwards. | Backoff timing; whether any events were lost (expect none). |
| **D-6 Kafka restart** | `docker compose restart kafka`. | Stall, then recovery, no loss. | Recovery time. |
| **D-7 Duplicate storm** | Stop the app, `POST /api/admin/replay` (`mode: EARLIEST`) for the group, start the app. | State identical afterwards; many `duplicate` / `stale` counts. | State diff before vs. after (expect none). |
| **D-8 Bad credential** | Register a source with `passwordEnvVar` naming a variable that does not exist on the workers. | Observe whether Connect rejects the config up front or the task fails later; watchdog escalates after 5 attempts if it fails. | Which one happened, and the exact message. |
| **D-9 Schema evolution** | `scripts/demo.sh registry-rule`, then `ALTER TABLE customers ADD COLUMN phone TEXT;` and then `ALTER TABLE customers RENAME COLUMN email TO mail;` | Add: flows through. Rename: rejected by the registry, connector fails, watchdog escalates. | Exactly what the registry and connector report. |

---

## 8. Known gaps (say these before the interviewer finds them)

1. One Kafka broker and one Connect worker: both are SPOFs here. One sink PostgreSQL is a SPOF for apply and queries.
2. No authentication on the API; secrets by environment variable only.
3. Reconciliation runs on demand for PostgreSQL upstreams and compares text, integer, numeric and boolean columns only. It is not scheduled, so TRUNCATE-style silent divergence is detected only when someone runs it.
4. Positions are only comparable within one log lineage: a recreated slot or a restore needs a re-snapshot.
5. Cross-table atomicity is not preserved: rows changed in one source transaction become visible separately.
6. The Spring application, the Kafka consumer, the JDBC classes and the Docker stack have not been run end to end (see the README). SQL was executed on PostgreSQL 16.
7. Apache Calcite federation is not built. Cross-source queries work because all sources land in one PostgreSQL.
8. The query role's `statement_timeout` is a session-overridable default. The service sets a client-side timeout as well.
