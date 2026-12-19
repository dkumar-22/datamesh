# DataMesh product guide

*Last updated 2026-12-19. Technical reference: [01-architecture.md](01-architecture.md). Failure analysis: [02-failure-modes.md](02-failure-modes.md). Decisions: [adr/](adr/).*

## 1. What DataMesh is

DataMesh copies changes from operational databases into one queryable place, within seconds, without touching the source application. It captures every insert, update and delete from a source database, keeps a correct up-to-date copy of each table, and (planned) lets you query across all sources with one SQL statement.

**The problem it solves.** Data lives in many databases (PostgreSQL for CRM, MySQL for orders). Analysts want to join them. Querying production directly is risky (load, locks), and nightly batch exports are stale and miss deletes. DataMesh streams changes instead.

**What it does**

- Registers a source database through a REST API and starts capturing its changes.
- Streams each change through Kafka, in order per row, in a typed binary format (Avro).
- Applies changes to a materialised copy so the result is correct even when messages repeat or arrive late.
- Isolates bad messages in a dead-letter queue instead of stopping the pipeline.
- Self-heals failed connectors with a bounded restart policy and exposes metrics.
- Planned: federated SQL across sources (Milestone 3) and distributed query execution (Milestone 4).

**What it deliberately does not do**

- It is not a general ETL tool: no transformations beyond type mapping.
- It does not write back to sources. Capture is read-only (least-privilege database user).
- It does not claim exactly-once delivery. It delivers at-least-once and makes the result effectively-once by applying changes idempotently (section 5).

**Who uses it.** A platform or data team that needs near-real-time, correct replicas of operational tables, with failure behaviour they can reason about.

## 2. Glossary

Every term used in this document, in plain words. Learn these first; the rest builds on them.

| Term | Plain definition | Where it matters in DataMesh |
| --- | --- | --- |
| CDC (Change Data Capture) | Reading a database’s changes (insert, update, delete) as a stream instead of re-querying whole tables. | The core idea of the product. |
| Log-based CDC | CDC that reads the database’s own change log, not the tables. No polling, sees deletes, no load on queries. | ADR-002. Chosen over polling and triggers. |
| WAL (Write-Ahead Log) | PostgreSQL’s durable log. Every change is written here before the table is changed. | Debezium reads it for PostgreSQL sources. |
| Binlog | MySQL’s equivalent of the WAL. Must be ROW format to carry full row images. | Debezium reads it for MySQL sources. |
| Logical decoding / pgoutput | PostgreSQL feature that turns raw WAL into row-level changes. pgoutput is the built-in output plugin. | Needs wal\_level=logical. |
| Replication slot | A bookmark on the server that stops PostgreSQL deleting WAL a consumer still needs. | Protects against loss, but unread WAL grows disk. Capped by max\_slot\_wal\_keep\_size. |
| Publication | The list of tables PostgreSQL publishes changes for. | One per source: dm\_pub\_\<id>. |
| REPLICA IDENTITY FULL | Makes PostgreSQL include the whole old row in updates and deletes. | Lets deletes and key changes be represented correctly. |
| LSN (Log Sequence Number) | A position in the PostgreSQL WAL. Always increases. | Used as the ordering value for PostgreSQL events. |
| GTID | MySQL’s global transaction id. | Keeps MySQL capture consistent across restarts. |
| Debezium | Open-source CDC engine. Runs inside Kafka Connect and reads the WAL or binlog. | The capture component. |
| Kafka | A distributed, durable, append-only log of messages split into partitions. | The backbone between capture and apply. |
| Topic / partition | A topic is a named stream. A partition is one ordered slice of it. Order is guaranteed only within a partition. | Key = primary key, so one row always lands in one partition. |
| Offset | A message’s position within a partition. | Committed after a successful apply. |
| Consumer group | Consumers sharing a topic, each partition handled by one member. | Scales apply work. Replay needs the group stopped. |
| Compacted topic | A topic that keeps at least the latest message per key, forever. | Lets state be rebuilt from Kafka alone (ADR-005). |
| Tombstone | A record that marks a key as deleted. In Kafka: a message with a null value. In the sink: a stored delete with its position. | Prevents old updates resurrecting a deleted row. |
| KRaft | Kafka’s built-in consensus mode, replacing ZooKeeper. | Fewer moving parts in the stack. |
| Kafka Connect | Framework that runs connectors as managed tasks with a REST API. | Hosts Debezium. DataMesh drives it over REST. |
| Connector / task | A connector is a configured job. It runs as one or more tasks. | One connector per source, named dm-\<id>, one task. |
| Avro | A compact binary format with a schema. Smaller than JSON and checked on write. | Wire format for change events. |
| Schema registry (Apicurio) | A service storing Avro schemas so messages carry only a small id. Enforces compatibility rules. | Stops producers breaking consumers silently. |
| Envelope | Debezium’s message shape: before, after, op, source, ts\_ms. | Parsed by EnvelopeMapper. |
| op code | c create, u update, d delete, r snapshot read. | Mapped to the Op enum. t (truncate) is rejected. |
| Snapshot | A one-time consistent read of existing rows when a source is first registered. | Gives a baseline before streaming. |
| At-least-once delivery | Every message is delivered one or more times. Duplicates are possible, loss is not. | What Debezium and Kafka give us. |
| Idempotent | Doing it twice has the same effect as doing it once. | How we turn at-least-once into correct results. |
| Effectively-once | Duplicates may arrive but the final state is as if each change applied once. | The guarantee DataMesh offers. |
| Conditional write | Store this only if it is newer than what is there. One atomic statement. | INSERT ... ON CONFLICT DO UPDATE ... WHERE newer. |
| Dead-letter queue (DLQ) | A side topic for messages that cannot be processed. | Holds a pointer (topic, partition, offset, error), not a copy. |
| Poison message | A message that fails every time it is retried. | Goes to the DLQ so it cannot block the partition. |
| Backoff | Waiting longer between retries (0.5s, 1s, 2s ... capped). | Used for retries and connector restarts. |
| Watchdog | A background loop that checks health and restarts what failed, within limits. | ConnectorWatchdog. |
| Replay | Re-reading history from an earlier offset to rebuild state. | Safe because apply is idempotent. |
| Schema drift | A source table’s columns changed. | Additive or widening changes apply. Breaking ones are held. |
| Federation (Milestone 3) | Querying several systems as if one, by pushing work to each. | Calcite live pushdown is planned. Today it is plain SQL over the materialised copies. |
| Pushdown | Sending filters or projections to the source instead of pulling all data. | Cuts data moved. |
| SPOF | Single point of failure: one component whose loss stops everything. | Listed honestly in section 7. |
| NFR | Non-functional requirement: latency, durability, availability, security. | Drives every ADR. |
| ADR | Architecture Decision Record: Context, Decision, Consequences. | docs/adr/ in the repo. |

## 3. Architecture and data flow

DataMesh is a hybrid: managed components (Debezium, Kafka, Apicurio) do capture and transport, and custom Java services own the control plane, correctness logic and, later, query planning. The managed parts are commodity and well understood. The custom parts hold the actual engineering value. ADR-001 records this choice.

```mermaid
flowchart LR
  subgraph SRC["Source databases"]
    PG[("PostgreSQL<br/>WAL + replication slot")]
    MY[("MySQL<br/>binlog ROW + GTID")]
  end

  subgraph CONNECT["Kafka Connect (Debezium)"]
    D1["Postgres connector<br/>dm-pg_crm"]
    D2["MySQL connector<br/>dm-mysql_shop"]
  end

  REG[["Apicurio schema registry<br/>(KafkaSQL storage)"]]

  subgraph KAFKA["Kafka"]
    T1["pg_crm.public.customers<br/>compacted, keyed by PK"]
    T2["mysql_shop.shop.orders<br/>compacted, keyed by PK"]
    DLQ["datamesh-cdc-dlq"]
  end

  subgraph APP["DataMesh application (Spring Boot)"]
    API["Source Connector Manager<br/>REST API, stateless"]
    WD["Watchdog<br/>bounded auto-restart"]
    CONS["Change consumer<br/>map, then idempotent apply"]
    DS["Dataset manager<br/>schema tracker, drift policy"]
    CP["Checkpoint tracker<br/>delta flush"]
    QS["Query service<br/>limits, read-only"]
    REC["Reconciler<br/>coordinator + workers"]
    REPLAY["Replay service"]
  end

  subgraph SINK["Sink PostgreSQL"]
    RAW[("dm_raw: JSONB latest state<br/>+ position, tombstones")]
    VIEWS[("dm: typed views")]
    META[("dm_meta: catalog,<br/>drift, checkpoints")]
  end

  PG --> D1
  MY --> D2
  D1 --> T1
  D2 --> T2
  D1 -. "register schemas" .-> REG
  D2 -. "register schemas" .-> REG
  T1 --> CONS
  T2 --> CONS
  CONS -. "decode via schema id" .-> REG
  CONS --> DS
  CONS -- "conditional upsert" --> RAW
  DS -- "register schema, rebuild view" --> META
  DS --> VIEWS
  CONS --> CP
  CP -- "add delta" --> META
  QS -- "datamesh_reader: SELECT on dm only" --> VIEWS
  REC -. "digest per bucket" .-> RAW
  REC -. "same digest, read-only login" .-> PG
  CONS -- "poison record pointer" --> DLQ
  API -- "PUT /connectors" --> CONNECT
  WD -- "restart failed tasks" --> CONNECT
  REPLAY -- "rewind group offsets" --> KAFKA
```

*The diagram above is the system as built. Capture, transport and apply are separate stages joined by Kafka.*

Read the top row left to right: capture, transport, apply. Each stage can fail and recover on its own because Kafka sits between them.

**The write path, step by step.**

1. **Register.** A client calls POST /api/sources. The Source Connector Manager validates the definition and turns it into a Debezium config. It sends that config to Kafka Connect with PUT, which is idempotent, so repeating it is harmless.
2. **Snapshot, then stream.** Debezium takes a consistent snapshot of the existing rows, then continues from the exact log position where the snapshot was taken. No change is missed or doubled at the handover.
3. **Publish.** Each change becomes an Avro envelope on a compacted Kafka topic named source.schema.table, keyed by primary key. The schema is registered in Apicurio.
4. **Consume.** The consumer reads a record, maps the envelope to a ChangeEvent with a log position, and records metrics.
5. **Apply.** The idempotent applier makes one conditional write to the sink. Outcome: APPLIED, DUPLICATE or STALE.
6. **Commit.** Only after the write returns does the consumer commit its Kafka offset.
7. **Fail safely.** Bad data goes to the dead-letter topic as a pointer. Transient errors retry with backoff. Neither blocks the partition.

**The control loop.** In parallel, the watchdog checks every connector every 30 seconds. A FAILED task is restarted with exponential backoff, up to an attempt cap, and the budget resets only after a stability window.

**Design rules that shape the picture.**

- The control plane stores nothing. Kafka Connect is the source of truth for connector state, so the manager can crash or be replaced freely (ADR-004).
- The pipeline is a pure function of Kafka: replay the topics and you get the same state (ADR-005).
- Correctness lives in one place, the conditional write, not scattered across retry code (ADR-003).

## 4. Building blocks

Each block has one job. The last column is what happens when it fails.

| Block | Job | Why this one | When it fails |
| --- | --- | --- | --- |
| Source databases (PostgreSQL 16, MySQL 8) | The systems of record. DataMesh only reads their change log. | Most common OLTP engines. Both support log-based CDC. | Capture pauses. Resumes from the stored position. Unread WAL accumulates on PostgreSQL (see WAL growth, section 6). |
| Debezium on Kafka Connect | Reads the WAL or binlog, takes the initial snapshot, emits change events. | Mature, handles snapshot-to-stream handover and schema history. | Connector or task goes FAILED. The watchdog restarts it with backoff. Offsets in Kafka mean it continues, not restarts. |
| Kafka (KRaft) | Durable, ordered, replayable buffer between capture and apply. | Decouples speed, survives consumer downtime, enables replay. | Producers and consumers stall. Data already written is safe. Single broker in dev is a SPOF (production needs 3). |
| Apicurio Registry | Stores Avro schemas and enforces compatibility. | Messages stay small. Bad schema changes are rejected early. | New schemas cannot be registered. Cached ones keep working. Own state is in Kafka (KafkaSQL). |
| Source Connector Manager (Spring Boot) | Stateless control plane. Turns a source definition into a Debezium config and applies it. | No database of its own, so nothing to lose or reconcile. | API unavailable. Connectors keep running. Restart it and it reads current state from Connect. |
| Connector watchdog | Detects FAILED tasks and restarts them, bounded. | Self-healing without a restart loop that hides a real fault. | After the attempt cap it stops and alerts. A human fixes the cause. |
| Change-event consumer | Reads topics, maps envelopes, applies idempotently, commits offsets after apply. | Offset-after-apply gives at-least-once with no loss. | Retries with backoff. Bad data goes to the DLQ. If the DLQ write fails, the record is redelivered, never skipped. |
| Idempotent applier + state store | Applies a change only if its log position is newer than the stored one. | Makes duplicates, reordering and replay harmless. | Store down: apply fails, offsets are not committed, consumption retries. |
| PostgreSQL sink (Milestone 2) | Durable materialised state, one raw table per dataset, typed views, catalog. | Conditional write is one atomic SQL statement. Typed SQL is queryable by Calcite later. | Same as above. State survives restarts so no replay from zero is needed. |
| Metadata catalog (Milestone 2) | Datasets, schema versions, held schema drift, sync checkpoints. | Schema changes become explicit and versioned. | Hot path does no catalog I/O when schema is unchanged, so catalog slowness does not stall apply. |
| Dead-letter topic | Holds pointers to unprocessable messages. | Pointer, not copy: no duplicated sensitive payloads, no schema drift of its own. | If unavailable, the original record is retried. Nothing is dropped. |
| Metrics (Micrometer, Prometheus) | Event counts, apply lag, dead letters. | Standard, scrapeable, alertable. | Blind spot but no data loss. |
| Query service (Milestone 3, partly built) | Runs read-only SQL over the typed views as a role that can only SELECT from schema dm. The service enforces a row cap, a timeout and a length limit. | Every source lands in one PostgreSQL, so a cross-source join is plain SQL. Calcite stays the plan for live pushdown. | Invalid SQL gets a 4xx. A timeout cancels the statement. The role cannot write or read raw tables. |
| Fragment coordinator and reconciliation (Milestone 4) | Runs fragments in parallel with bounded concurrency, retries on another worker, quarantines failing workers, enforces timeouts and supports cancel. Reconciliation uses it to compare source and sink digests per hash bucket. | Pure JDK, so failures can be injected in unit tests. Workers are in-process today. The Worker interface is where a remote worker would plug in. | A failed or hung worker is retried elsewhere. If buckets cannot be read the report says INCOMPLETE, never CLEAN. |

## 5. Core guarantees

Three guarantees define correctness. Everything else in the design exists to support them.

**1. No loss.** A change is never dropped. Debezium reads from a durable log position. Kafka stores messages before acknowledging. The consumer commits its offset only after the change is applied. A crash at any point re-reads, never skips.

**2. Per-row order.** Changes to one row are applied in the order the database made them. Topics are keyed by primary key, so all changes for a row go to one partition, and Kafka orders within a partition. There is no ordering across rows or tables, and none is claimed.

**3. Effectively-once result.** Duplicates and replays do not change the outcome.

**How guarantee 3 works.** Each event carries a log position: the LSN for PostgreSQL, or binlog file, offset and row for MySQL. The sink stores the position of the last event applied to each row, and accepts a new event only if its position is strictly greater. In SQL:

```
INSERT ... ON CONFLICT (row_key) DO UPDATE SET ...
WHERE (new.major, new.minor, new.tiebreak) > (stored.major, stored.minor, stored.tiebreak)
```

The outcome is one of three:

- APPLIED: newer than stored, state changed.
- DUPLICATE: exactly this position was already applied (redelivery).
- STALE: a newer position is already stored (late or replayed event).

**Why it is correct.** For one row the result is the event with the highest position seen so far. Taking a maximum over a totally ordered set gives the same answer for any order and any number of repeats. So retries, redelivery, replay and out-of-order arrival all converge to the same state.

**Worked example.** Row 7 receives update A (position 10), update B (position 20), then delete D (position 30). Delivery order is B, A, D, B (a late A and a duplicate B).

1. B arrives first: stored position none, so APPLIED. Row = B at 20.
2. A arrives: 10 is not greater than 20, so STALE. Row unchanged.
3. D arrives: 30 is greater than 20, so APPLIED. Row becomes a tombstone at 30.
4. B arrives again: 20 is not greater than 30, so STALE. The row stays deleted.

Without tombstones, step 4 would resurrect the row. That is why deletes are stored as positioned records, not removed.

**What was actually tested.** The rule is covered by unit tests, including a seeded random test over 400 events replayed twice with 300 extra duplicates and shuffled. A deliberate break of the rule made 5 of 9 applier tests fail, which shows the tests can detect a regression. The SQL form was run against a real PostgreSQL 16: all three outcomes, tombstones, comparison across major, minor and tiebreak, and 8 parallel writers over shared keys with duplicates, which all converged to the highest position per key.

**Limits of the guarantee.** Positions are only comparable within one log lineage. After a PostgreSQL failover or a restored slot, positions can restart, and the guarantee breaks until the dataset is re-snapshotted. There is no atomicity across tables: a transaction touching two tables may be visible in one before the other.

## 6. Case handbook

How each situation is handled, grouped by where it happens. The Status column says how far it is proven, so you never claim more than is true.

- **Unit-tested**: covered by automated tests that run without external systems.
- **SQL-tested**: the SQL was executed against a real PostgreSQL 16.
- **Designed**: implemented in code and documented, but not yet run end to end (needs Docker and Maven access, see section 11).

### Data changes

| Case | What happens | Status |
| --- | --- | --- |
| New row (op c) | Position is newer than nothing, so APPLIED. Row stored as JSONB. | Unit-tested, SQL-tested |
| Update (op u) | Newer position replaces the stored image. | Unit-tested, SQL-tested |
| Delete (op d) | Stored as a tombstone with the delete’s position. Row disappears from the typed view but old events cannot revive it. | Unit-tested, SQL-tested |
| Primary key changes | Debezium emits a delete for the old key and a create for the new one. Each is a different row id, both handled normally. | Designed |
| Initial snapshot (op r) | Existing rows arrive as reads, treated like creates. Live changes during the snapshot carry later positions and win. | Designed |
| NULL column values | Preserved. The row image keeps null keys (a plain map copy would drop them). | Unit-tested |
| 64-bit integers | Serialised as exact JSON integers, never through floating point. | Unit-tested |
| Binary and decimal columns | Binary is base64. Decimals are emitted as strings (decimal.handling.mode=string), then cast to NUMERIC in the typed view. | Binary and decimal config unit-tested. Reading Avro logical-type properties is Reviewed only |
| TRUNCATE | Not captured. The mapper rejects op t instead of ignoring it, so it shows up as a dead letter. | Unit-tested. Gap documented |
| Same table name in two sources | Row id is source / table / key and dataset id includes the source, so they never collide. | Unit-tested |

### Delivery and ordering

| Case | What happens | Status |
| --- | --- | --- |
| Duplicate delivery | Position equals stored: DUPLICATE, no change. | Unit-tested, SQL-tested |
| Late or reordered event | Position below stored: STALE, no change. | Unit-tested, SQL-tested |
| Late update after a delete | Tombstone position is higher, so STALE. No resurrection. | Unit-tested, SQL-tested |
| MySQL multi-row event (same file and offset) | The row index within the event is the tiebreak, so the position is still strictly ordered. | Unit-tested, SQL-tested |
| Concurrent writers on the same key | The conditional write is one atomic statement. No application locks. | SQL-tested (8 sessions, 0 mismatches) |
| Consumer crashes after apply, before commit | Offset not committed, event redelivered, applies as DUPLICATE. | Designed, property-tested at the applier |
| Replay from an earlier offset | Whole history re-applies and converges to the same state. Group must be stopped first. | Unit-tested at the applier. Offset reset is Designed |
| Hot key | All changes for one key go through one partition in order. That key is limited to one consumer’s speed. Accepted trade-off for ordering. | Designed |

### Bad data and downstream failure

| Case | What happens | Status |
| --- | --- | --- |
| Malformed or unmappable message | Non-retryable. Goes to the DLQ as a pointer: topic, partition, offset, error. Partition keeps moving. | Designed |
| DLQ publish fails | The record is redelivered, never skipped. | Designed |
| Transient sink error | Retried without limit, backoff 1s doubling to 30s (see the next row). | Designed |
| Sink down for a long time | Classified as infrastructure from the SQLSTATE and exception type. The record is retried without limit with 1s to 30s backoff, so the partition pauses, lag grows, and nothing is dead-lettered. Data errors skip retries and go straight to the DLQ. | Unit-tested (classifier). Error-handler wiring is Reviewed only |
| Poison message loop | DLQ topic name has no dots, so the consumer’s topic pattern cannot re-consume it. | Designed |

### Infrastructure failures

| Case | What happens | Status |
| --- | --- | --- |
| Connector task FAILED | Watchdog restarts it with exponential backoff and an attempt cap. | Unit-tested (policy) |
| Flapping connector | Budget resets only after a stability window of healthy checks, so a connector that dies every minute still exhausts its attempts. Found and fixed during the build. | Unit-tested |
| Attempts exhausted | Watchdog stops restarting and the source is reported FAILED for a human. | Unit-tested (policy) |
| Kafka Connect worker down | Connectors stop. On restart they resume from offsets stored in Kafka. Single worker is a SPOF in the dev stack. | Designed |
| Source database down | Debezium retries, then resumes from the stored position. | Designed |
| WAL growth from a stalled slot | PostgreSQL keeps WAL for the slot. max\_slot\_wal\_keep\_size=2GB caps it. Past the cap the slot is invalidated and the source needs a fresh snapshot. Alert on slot lag. | Designed |
| Schema registry down | Cached schemas keep working. New schema registration waits. | Designed |
| Broker down | Producers and consumers stall and resume. Single broker in dev is a SPOF. | Designed |
| Lost state store | Rebuild by replay. Possible because topics are compacted and keep the latest image per key. | Designed (flaw found and fixed, see ADR-005) |
| PostgreSQL failover on the source | Positions may restart. Idempotent ordering breaks until the dataset is re-snapshotted. | Gap, documented |

### Schema change

| Case | What happens | Status |
| --- | --- | --- |
| Column added | Additive. New schema version, new column nullable (older rows have no value). View rebuilt. | Unit-tested |
| Type widened (INTEGER to BIGINT) | Applied as a new version. | Unit-tested |
| Anything to TEXT | Allowed, every value has a text form. | Unit-tested |
| Column removed or type narrowed | Held as pending drift. Raw data keeps flowing. Typed view stays on the old schema until an operator accepts. | Unit-tested |
| Breaking and additive in one change | Nothing applied partially. The whole change is held. | Unit-tested |
| Unknown Debezium logical type | Falls back to TEXT, not a guess. | Unit-tested |
| Dataset name over 63 bytes | Shortened with a hash suffix so two long names cannot collapse into one table. | Unit-tested |
| Hostile column or dataset name | Validated against a strict alphabet and quoted. Values are always bound parameters. | Unit-tested |

### Security and operations

| Case | What happens | Status |
| --- | --- | --- |
| Database password | Never stored. A source holds only an environment variable name. Kafka Connect resolves it at runtime. .env is git-ignored. | Unit-tested (config), Designed (runtime) |
| Capture user | Least privilege: replication and read only, no write access to the source. | Designed |
| API access | Not authenticated yet. Must sit behind a gateway. Documented gap. | Gap, documented |

## 7. Failure handling and recovery drills

**Principles.** Four rules explain every failure decision in DataMesh.

1. **Never lose, never skip.** A record is either applied, dead-lettered, or retried. There is no fourth path.
2. **Separate bad data from broken infrastructure.** Bad data is isolated so it cannot block healthy data. Infrastructure failures pause work and resume. The consumer makes this call with a failure classifier that reads the database’s SQLSTATE and the exception type.
3. **Bound every restart.** Unbounded restarts hide faults and burn resources, so connector restarts have an attempt cap and backoff, and exhaustion raises an alert. Waiting for a dependency is the one unbounded loop: it retries with capped backoff and shows up as lag.
4. **Be able to rebuild.** State can be recomputed from Kafka, so losing a store is slow, not fatal.

**Single points of failure in the dev stack.** One Kafka broker, one Kafka Connect worker, one schema registry, one PostgreSQL sink. Production needs three brokers with replication factor 3 and min.insync.replicas 2, several Connect workers in a group, and a replicated sink. These are known and listed, not hidden.

**Alerts that matter.** Connector in FAILED state. Restart budget exhausted. Dead-letter count rising. Consumer lag growing. PostgreSQL replication slot lag or retained WAL near the cap. Schema drift held.

**Drills.** Run these to prove behaviour rather than assert it. Each says what to do and what you should see.

| Drill | Do | Expect |
| --- | --- | --- |
| D-1 Duplicate delivery | Stop the consumer after apply but before commit, restart. | Events re-delivered, counted as DUPLICATE. Row state unchanged. |
| D-2 Poison message | Produce a malformed record to a change topic. | One dead-letter pointer. Next records still apply. |
| D-3 Connector failure | Break the source password, wait, fix it. | Connector FAILED, watchdog retries with backoff, recovers when fixed. |
| D-4 Restart budget | Keep the source broken past the attempt cap. | Watchdog stops, source stays FAILED, alert condition met. |
| D-5 Kafka Connect crash | Kill the Connect container, start it. | Connectors resume from stored offsets, no gap in data. |
| D-6 Consumer replay | Stop the group, reset offsets to the start, start it. | Millions of STALE or DUPLICATE outcomes, final state unchanged. |
| D-7 Stalled slot | Stop the consumer and write heavily to the source. | Slot lag grows. Capped by max\_slot\_wal\_keep\_size. Alert fires first. |
| D-8 Schema change | Add a column on the source. Then drop one. | Add: new schema version. Drop: held as drift, raw data still flows. |
| D-9 Registry outage | Stop Apicurio for a minute. | Existing traffic continues from cached schemas. New schema registration waits. |

**Status.** The drills are written for the Docker stack, which could not be started in the build environment (no Docker daemon). The logic behind D-1, D-4 and D-8 is unit-tested. The rest are expected behaviour from the design and are listed as not yet observed.

## 8. Data model and schema evolution

**Three layers.** Data moves through three layers, each with one purpose.

| Layer | Where | Holds | Purpose |
| --- | --- | --- | --- |
| Change log | Kafka, one compacted topic per source table | Every change as an Avro envelope, keyed by primary key | Durable, replayable source of truth for the pipeline |
| Raw state | PostgreSQL schema dm\_raw, one table per dataset | Latest image per row as JSONB, delete flag, log position | Correct, idempotent materialisation. Schema-agnostic, so a schema change never blocks writes |
| Typed view | PostgreSQL schema dm, one view per dataset | Live rows with typed columns from the current schema version | What analysts and the federation engine query |

**Raw table columns.** row\_key (primary key), data (jsonb, null for a delete), deleted, pos\_major, pos\_minor, pos\_tiebreak (the log position), updated\_at. A check constraint enforces that deleted is true exactly when data is null.

**Catalog tables (schema dm\_meta).**

| Table | Holds |
| --- | --- |
| dataset | dataset id, source, source table, state (ACTIVE or SCHEMA\_DRIFT) |
| schema\_version | dataset id, version number, columns as JSON. Immutable history |
| schema\_drift | at most one held breaking change per dataset, with the reason |
| checkpoint | per-dataset phase (SNAPSHOT or STREAMING), events applied, last position |

**Why JSONB plus a typed view, not one typed table.** A typed table must be altered whenever the source changes, and the alter can fail or lock. Writing raw JSONB never fails on a schema change. The view is dropped and recreated in the same transaction as the new schema version (CREATE OR REPLACE VIEW cannot change a column’s type), so readers never see a half-applied change.

**Position encoding.** A position is three numbers compared as one tuple.

| Source | major | minor | tiebreak |
| --- | --- | --- | --- |
| PostgreSQL | LSN | 0 | 0 |
| MySQL | binlog file sequence | offset in file | row index within a multi-row event |

The binlog file sequence is parsed numerically from the file name suffix, so mysql-bin.000010 correctly sorts after mysql-bin.000009.

**Type mapping.** Avro types and Debezium logical-type names map to SQL types.

| Wire type | SQL type in the view |
| --- | --- |
| int, long, float, double, boolean, string | integer, bigint, double precision, boolean, text |
| io.debezium.time.MicroTimestamp | timestamp (from microseconds since epoch) |
| io.debezium.time.Timestamp | timestamp (from milliseconds since epoch) |
| io.debezium.time.Date | date (from days since epoch) |
| io.debezium.time.ZonedTimestamp | timestamptz |
| decimal (as string) | numeric |
| bytes | bytea (from base64) |
| record, array, map, io.debezium.data.Json | jsonb |
| Unknown logical type | text, never a guess |

**Schema evolution policy.**

| Change | Class | Action |
| --- | --- | --- |
| Column added | Additive | Apply automatically as a new version. New column is nullable |
| Type widened (integer to bigint, to numeric, to double, anything to text) | Widening | Apply automatically as a new version |
| Column removed | Breaking | Hold. Raw data keeps flowing. Operator accepts or rejects |
| Type narrowed or incompatible | Breaking | Hold, same as above |
| Breaking plus additive in one change | Breaking | Hold the whole change. Never apply part of it |

**Verified.** The view conversions were run against PostgreSQL 16: epoch microseconds became 2023-11-14 22:13:20, days since epoch became 2023-12-09, base64 became bytea, nested JSON stayed JSON.

## 9. API, configuration and operations reference

**Register a source.** The password is never sent. You send the name of an environment variable that Kafka Connect can read.

```
POST /api/sources
{
  "id": "pg_crm",
  "type": "POSTGRES",
  "host": "postgres", "port": 5432,
  "database": "crm",
  "username": "debezium",
  "passwordEnvVar": "DM_PG_PASSWORD",
  "tables": ["public.customers"]
}
```

Validation: id matches `^[a-z][a-z0-9_]{1,30}$`. passwordEnvVar matches `^[A-Z][A-Z0-9_]*$`. Tables are schema.table. For MySQL, each table must belong to the named database.

| Endpoint | Purpose |
| --- | --- |
| POST /api/sources | Register a source. Idempotent: applying the same definition again changes nothing |
| GET /api/sources | List sources with connector state, task states and a running flag |
| GET /api/sources/{id} | One source |
| POST /api/sources/{id}/restart | Restart the connector and its tasks |
| POST /api/sources/{id}/pause | Pause capture. Position is kept |
| POST /api/sources/{id}/resume | Resume capture |
| DELETE /api/sources/{id} | Remove the connector |
| POST /api/admin/replay | Reset a consumer group’s offsets. Body: group, topics, mode (EARLIEST or TIMESTAMP), timestampMs. The group must be stopped |
| GET /actuator/health | Health with details |
| GET /actuator/prometheus | Metrics |

Errors are returned as RFC 7807 problem documents.

**Generated connector settings.** What DataMesh sends to Kafka Connect for each source, and why.

| Setting | Value | Reason |
| --- | --- | --- |
| tasks.max | 1 | A log can only be read in order by one reader |
| topic.prefix | source id | Topics are named \<id>.\<schema>.\<table> |
| database.password | `${env:VAR}` | Secret resolved by Connect, never stored |
| snapshot.mode | initial | Consistent snapshot, then stream from that exact position |
| tombstones.on.delete | true | Lets Kafka compaction purge deleted keys |
| decimal.handling.mode | string | Exact decimals without decoding logical types |
| heartbeat.interval.ms | 10000 | Advances the slot when tables are idle, so WAL does not pile up |
| topic.creation.default.cleanup.policy | compact | State can be rebuilt from the topic |
| key and value converters | Apicurio Avro, Confluent wire format | Compact, schema-checked, standard tooling |
| PostgreSQL: plugin.name, slot.name, publication.name | pgoutput, dm\_\<id>, dm\_pub\_\<id> | Built-in plugin, one slot and publication per source |
| MySQL: database.server.id | derived from the id | Unique replica id so sources do not clash |
| MySQL: schema.history.internal.kafka.\* | topic per source | Debezium needs historic DDL to decode old binlog rows |

**Application settings (datamesh.\*).**

| Key | Default | Meaning |
| --- | --- | --- |
| connect.url | http://localhost:8083 | Kafka Connect REST |
| connect.topic-partitions | 3 | Partitions for change topics |
| connect.replication-factor | 1 | Set to 3 in production |
| connect.auto-create-publication | false | Whether Debezium may create the publication. Default is a pre-created, least-privilege publication |
| cdc.group-id | datamesh-reference-sink | Consumer group |
| cdc.topic-pattern | \<id>.\<schema>.\<table> regex | Matches change topics only, not heartbeat or history topics |
| cdc.dlq-topic | datamesh-cdc-dlq | Dead-letter pointers. No dots, so it cannot match the pattern above |
| cdc.replay-on-start | false | Opt-in rebuild: rewind to the start of each topic so the sink is rebuilt. Off by default because the sink resumes from committed offsets |
| sink.checkpoint-flush-ms | 5000 | How often sync progress is persisted to the catalog |
| watchdog.max-restart-attempts | 5 | Restart budget |
| watchdog.base-backoff-seconds / max-backoff-seconds | 30 / 600 | Doubling backoff, capped |
| watchdog.stable-after-seconds | 300 | Healthy time before the budget resets |
| spring.datasource.url / username / password | SINK\_DB\_URL, SINK\_DB\_USER, SINK\_DB\_PASSWORD | The DataMesh sink database. The schema script is applied at startup and is idempotent |

**Metrics.**

| Metric | Meaning |
| --- | --- |
| datamesh.cdc.events{source, result} | Events by outcome: applied, duplicate, stale |
| datamesh.cdc.lag | Time from source commit to apply |
| datamesh.cdc.dead\_lettered | Messages sent to the DLQ |

**Environment variables.** POSTGRES\_ADMIN\_PASSWORD, DBZ\_PG\_PASSWORD, MYSQL\_ROOT\_PASSWORD, DBZ\_MYSQL\_PASSWORD, and SINK\_DB\_PASSWORD for the DataMesh sink database (port 5434), and READER\_DB\_PASSWORD for the read-only query role. Copy .env.example to .env (git-ignored) and change every value. The compose file refuses to start without them.

**Run a query.** POST /api/query with a body like `{"sql": "SELECT * FROM dm.\"pg_crm__public__customers\" LIMIT 10", "maxRows": 100}`. The response has `columns`, `rows`, `truncated` and `elapsedMs`. Only SELECT on schema dm can succeed, because the database role is the boundary, not the service. Server limits cap maxRows, run time and SQL length. Bad SQL returns 400, a timeout returns 408.

**List datasets.** GET /api/datasets returns each dataset with its schema version, drift state, sync phase and last applied position. This is the freshness view.

**Note on the status codes.** They come from QueryException.statusForSqlState. The mapping was unit-tested, the HTTP layer was not run.

**Reconcile a table.** POST /api/reconcile with `{"sourceId": "pg_crm", "table": "public.customers", "buckets": 16}`. The response has `status` (CLEAN, DIVERGED or INCOMPLETE), the differing buckets with missing, extra and changed keys (capped at 100 each), and any buckets that could not be read. It needs a read login for the upstream in `datamesh.reconcile.sources.<id>`, with the password in an environment variable. Run it at a quiet moment, because changes still in flight look like divergence.

**Demo script.** scripts/demo.sh supports up, register, status, changes, topics, metrics, registry-rule and down.

## 10. Security, scalability and observability

### Security

| Area | What is done | Remaining gap |
| --- | --- | --- |
| Secrets | Source definitions hold only an environment variable name. Connect resolves it at runtime. .env is git-ignored. Only .env.example with placeholders is committed. | Use a real secret manager (Vault, cloud KMS) in production |
| Source access | A dedicated capture user with replication and read rights only. MySQL user has the minimum grants. | None for the dev stack |
| Injection | Dataset and column names are validated against a strict alphabet and quoted. Values are bound parameters. Hostile names are rejected before any SQL is built. | None known |
| Ad-hoc queries | A dedicated role, datamesh\_reader, with SELECT on schema dm only. No access to raw tables or the catalog. Attack-tested on real PostgreSQL: INSERT, UPDATE, DDL, COPY PROGRAM, pg\_read\_file, CREATE EXTENSION, SET ROLE and ALTER ROLE were all refused. The service does not inspect SQL text on purpose, since filtering is bypassable. It adds a row cap, a client-side timeout and a read-only transaction | The role’s statement\_timeout is only a default and a session can reset it, so a database-level cap needs a connection pooler or cluster setting |
| Input validation | Source id, env var name, table names and MySQL database membership are validated on registration. | None known |
| API | No authentication or authorisation yet. | Put behind a gateway, or add OAuth2 and role checks. Highest-priority security gap |
| Transport | Plain connections inside the compose network. | TLS for Kafka, Connect, registry and databases in production |
| Data in the DLQ | Pointers only, so sensitive row data is not copied to a second place. | None |
| Audit | Not implemented. | Log who registered, paused or replayed a source |

### Scalability

| Dimension | How it scales | Limit |
| --- | --- | --- |
| More tables | More topics. Each is partitioned, so apply parallelism grows with partitions | Connect task count: one task per source because a log is read in order |
| More throughput on apply | Add consumers to the group, up to the partition count. Keyed by primary key, so order per row holds | One hot key is serialised in one partition |
| More sources | One connector per source. Add Connect workers to spread them | Each connector is single-threaded on its log |
| Large queries | Plain SQL on PostgreSQL today (a read replica is the next step). Calcite pushdown is planned. The coordinator parallelises reconciliation, not user queries | One sink instance, JSONB scans |
| Storage | Compacted topics hold roughly the live row count, not the history. Sink grows with rows | Raw JSONB is larger than typed columns. Acceptable trade-off for schema safety |

**Bottleneck order to expect.** First the single-threaded log reader per source, then hot keys, then sink write rate. Each has a different fix (split sources by table group, re-key or accept, batch writes).

### Observability

| Signal | Source | Use |
| --- | --- | --- |
| Apply outcomes | datamesh.cdc.events by source and result | A rising STALE or DUPLICATE ratio means redelivery or replay in progress |
| End-to-end lag | datamesh.cdc.lag | Primary freshness measure. Alert on growth |
| Dead letters | datamesh.cdc.dead\_lettered | Any non-zero rate needs a look |
| Connector state | GET /api/sources and the watchdog | FAILED or exhausted budget |
| Slot lag (PostgreSQL) | pg\_replication\_slots on the source | Retained WAL near the cap |
| Consumer lag | Kafka consumer group lag | Falling behind |

Grafana dashboards and OpenTelemetry tracing are part of the original design and are not built yet. The metrics above are exposed in Prometheus format.

## 11. Milestones: built, verified, planned

As of 2026-12-19. 155 automated tests pass on the portion of the code that does not need external libraries. Verification is described in three grades so nothing is overstated.

| Milestone | Scope | Built | Verified how | Still open |
| --- | --- | --- | --- | --- |
| M1 Capture and idempotent apply | Source API, Debezium config generation, watchdog, consumer, DLQ, replay, Docker stack | Yes | Core logic: unit tests, mutation check, 400-event property test. Compose file: validated by docker compose config. Diagrams: parsed | Spring and Kafka classes were never compiled. The stack was never started (no Docker daemon, Maven Central blocked in the build sandbox) |
| M2 Durable materialisation | PostgreSQL store, catalog, schema versioning and drift, typed views, checkpoints, failure classification | Yes: store, catalog, SQL, repositories, checkpoints, classifier, consumer wiring, sink database in compose | SQL executed on real PostgreSQL 16: ordering, tombstones, 8 parallel writers, schema lifecycle, checkpoints. Found and fixed a view-rebuild bug this way. Classifier, tracker, JSON and SQL generators are unit-tested. JDBC classes and Spring wiring are compile-checked only (no JDBC driver, no Maven Central) | Run end to end with Docker. Confirm the connect.name properties on real Avro messages |
| M3 Query service (Calcite not built) | Built: read-only query API, least-privilege reader role, dataset freshness listing, cross-source joins as plain SQL. Not built: Apache Calcite planner and live pushdown | Partly: query service, reader role, dataset listing | Reader role attacked on real PostgreSQL 16: writes, DDL, COPY PROGRAM, file reads, SET ROLE and raw-table reads all refused. Limits, formatter and service unit-tested with fakes. Found that the session can override the role’s statement\_timeout, so the service sets its own client-side timeout | Calcite needs Maven Central to resolve. The query controllers and JDBC service are compile-checked only |
| M4 Coordinator and reconciliation | Fragment coordinator (backpressure, retries, quarantine, timeouts, cancel) and a bucketed source-versus-sink reconciler | Yes: in-process workers, JDBC row sources for PostgreSQL upstreams, POST /api/reconcile | Unit tests with injected failures: concurrency never above the cap, retry on another worker, quarantine, hung-worker timeout, cancel keeps partial results, unreadable buckets give INCOMPLETE and never CLEAN. Suite repeated 8 times with no flaky result. The reconcile SQL ran on PostgreSQL 16: matching data shows no difference, injected changes appear in exactly the predicted buckets, and SQL buckets equal Java buckets for 706 keys including unicode. The JDBC classes and wiring are tested with fakes only | No network transport for remote workers. Reconciliation is on demand, not scheduled. It covers PostgreSQL upstreams and compares only text, integer, numeric and boolean columns, so a difference confined to timestamps, floats, bytes or JSON is not detected |

**Verification grades.**

1. **Executed**: the code or SQL actually ran and the result was checked. Applier logic, position ordering, config generation, schema policy, JSON round trip, and all PostgreSQL SQL.
2. **Compiled only**: the code builds but was not run. The JDBC repositories.
3. **Reviewed only**: written and read carefully, never built. The Spring wiring, Kafka consumer, Avro conversion, REST client.

**What it takes to close the gaps.** Allow repo.maven.apache.org in the sandbox network settings so Maven can build the Spring layer, and run docker compose up on a machine with Docker. Both are first-run steps in the README, and any failure there is expected to be small wiring issues, not design problems.

**Design flaws found and fixed during the build**.

| Flaw | Why it was wrong | Fix |
| --- | --- | --- |
| Time-based topic retention | A rebuild would silently lose rows that had not changed within the retention window | Compacted topics |
| Restart budget reset on any healthy check | A connector that failed every minute would flap forever | Budget resets only after a stability window |
| DLQ name matched the consumer’s topic pattern | Dead letters could be re-consumed in a loop | DLQ name has no dots |
| CREATE OR REPLACE VIEW for schema changes | PostgreSQL cannot change a view column’s type this way, so widening would crash | Drop and create in one transaction |
| Checkpoints stored as cumulative counts | After a restart the in-memory count starts at zero and would overwrite the stored total | Flush deltas that SQL adds to the stored total. Phase never reverts and position only moves forward |
| Relying on the reader role's statement_timeout | A session can reset it, and a test let a 17 second sleep run past a 15 second cap | The service sets a client-side JDBC timeout as well |
