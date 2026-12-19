# DataMesh architecture (Milestone 1: CDC foundation)

This document explains **what the system does, how data flows, and where each guarantee comes from**.
The decisions behind it are in [`adr/`](adr/). The failure analysis is in
[`02-failure-modes.md`](02-failure-modes.md).

## 1. What Milestone 1 delivers

Continuously capture every insert, update and delete from PostgreSQL and MySQL, move them reliably through
Kafka with managed schemas, and apply them to a copy so that the copy is **correct even though delivery is
at-least-once**. Plus a control plane to register and operate those sources, and the safety nets
(self-healing, DLQ, replay, metrics) a real system needs.

Not yet built (and not claimed): durable materialisation (M2), the federated SQL engine (M3), the
distributed executor (M4). MongoDB, REST and Kafka-as-source connectors are future work.

## 2. The big picture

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
    STORE[("State store<br/>in-memory in M1")]
    REPLAY["Replay service"]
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
  CONS --> STORE
  CONS -- "poison record pointer" --> DLQ
  API -- "PUT /connectors" --> CONNECT
  WD -- "restart failed tasks" --> CONNECT
  REPLAY -- "rewind group offsets" --> KAFKA
```

## 3. Components

| Component | Responsibility | State it owns | Notes |
|---|---|---|---|
| PostgreSQL / MySQL | System of record | The data and its commit log | Configured for logical decoding / ROW binlog |
| Debezium (Kafka Connect) | Read the commit log, emit one event per row change | Its position, in Kafka (`datamesh_connect_offsets`) | One task per source: a log has one ordered reader |
| Kafka | Durable, ordered-per-key transport | Change topics, offsets | Compacted topics keyed by primary key |
| Apicurio registry | Store Avro schemas, enforce compatibility | Schemas (in a Kafka topic) | Messages carry a 4-byte schema id, not the schema |
| Source Connector Manager | Register and operate sources | **None** (Kafka Connect is the truth) | `POST /api/sources` is idempotent |
| Watchdog | Restart FAILED connectors safely | Retry budget per connector (memory) | Backoff, attempt cap, stability window |
| Change consumer | Decode, map, apply, count | Nothing durable in M1 | Offsets committed after apply |
| State store | Hold current state per row | Rows plus delete tombstones | Interface is the M2 seam |
| DLQ publisher | Record unprocessable events | DLQ topic | Pointers, not payload copies |
| Replay service | Rewind a consumer group | None | Group must be stopped |

## 4. Data contracts

**Topic name:** `<sourceId>.<schema-or-database>.<table>`, for example `pg_crm.public.customers`. The
source id (`[a-z][a-z0-9_]{1,30}`) is also the connector name suffix, the Postgres slot suffix and the
metrics tag, which is why its alphabet is deliberately strict.

**Record key:** the row's primary key. Kafka's partitioner hashes the key, so **all changes to one row go
to one partition and stay in order**. This is the only ordering guarantee we rely on, and it is enough.

**Record value (Debezium envelope):**

```json
{
  "op": "u",
  "before": { "customer_id": 1, "customer_name": "Asha Rao", "email": "asha@example.com" },
  "after":  { "customer_id": 1, "customer_name": "Asha Rao-Menon", "email": "asha@example.com" },
  "source": { "connector": "postgresql", "schema": "public", "table": "customers",
              "lsn": 24823912, "txId": 744, "snapshot": "false" },
  "ts_ms": 1766150000123
}
```

`op` is `r` (snapshot read), `c`, `u` or `d`. A delete is followed by a **tombstone** (same key, null
value) so Kafka compaction can eventually drop the key.

**Wire format:** Avro in the Confluent layout (magic byte `0`, 4-byte schema id, Avro payload), so any
standard deserializer can read it. Producer-side (`DebeziumConfigFactory`) and consumer-side
(`application.yml`) settings must agree, or decoding fails.

**Position** (`Position` record) is the total order used by the sink:

| Source | Position |
|---|---|
| PostgreSQL | WAL LSN |
| MySQL | binlog file sequence, then byte offset, then row index within the event |

## 5. Flow A: registering a source

```mermaid
sequenceDiagram
  autonumber
  participant U as Operator
  participant API as Connector Manager
  participant C as Kafka Connect
  participant DB as Source database
  participant K as Kafka
  U->>API: POST /api/sources (id, host, db, tables, passwordEnvVar)
  API->>API: Validate (id alphabet, qualified tables, env var NAME not a password)
  API->>API: Build Debezium config (password = ${env:NAME})
  API->>C: PUT /connectors/dm-id/config (idempotent create or update)
  C->>C: Resolve ${env:NAME} inside the worker
  C->>DB: Connect with the least-privilege replication user
  C->>K: Create topics (compacted, N partitions)
  API-->>U: 201 with state (PENDING or RUNNING), never the config or secret
```

## 6. Flow B: from snapshot to streaming (the hard part)

The connector must deliver every row that existed *and* every change after, with no gap and no loss.

```mermaid
sequenceDiagram
  autonumber
  participant D as Debezium connector
  participant DB as Source database
  participant K as Kafka
  Note over D,DB: Phase 1: pin a consistent point
  D->>DB: PostgreSQL: create replication slot (gives a consistent LSN)
  D->>DB: MySQL: brief global read lock, read binlog position, start consistent read transaction, release lock
  Note over D,DB: Phase 2: snapshot at that point
  D->>DB: SELECT rows of each captured table (repeatable-read view)
  D->>K: op=r events, all stamped with the snapshot position
  Note over D,DB: Phase 3: stream from exactly that point
  D->>DB: Read the log from the saved position onward
  D->>K: op=c / u / d events, each with its own, later position
  Note over D,K: Offsets (positions) are saved in Kafka only after Kafka acknowledged the events
```

Why the sink handles the seam safely: every snapshot row carries the snapshot position and every streamed
change carries a strictly later one. A snapshot row delivered *after* a streamed change to the same row is
`STALE` and ignored.

If the connector dies **during** the snapshot, it starts the snapshot over after restart (extra `r` events,
harmless). If it dies **after**, it resumes streaming from the last saved position.

## 7. Flow C: what the consumer does with each record

```mermaid
flowchart TD
  A["Poll record"] --> B{"Decodes with<br/>the registry?"}
  B -- "no" --> X["Not retryable"]
  B -- "yes" --> C["EnvelopeMapper"]
  C --> D{"Data change?"}
  D -- "tombstone, heartbeat" --> I["count ignored"]
  D -- "malformed or no key" --> X
  D -- "yes" --> E["IdempotentApplier: write if position is newer"]
  E --> F{"Outcome"}
  F -- "APPLIED" --> G["count applied, record lag"]
  F -- "DUPLICATE or STALE" --> H["count, no state change"]
  E -- "transient error" --> R["Retry: 0.5s doubling to 10s, 5 times"]
  R -- "still failing" --> X
  R -- "recovered" --> E
  X --> P["Write pointer to DLQ, synchronously"]
  P -- "DLQ write failed" --> Q["Do NOT skip: container redelivers the record"]
  P -- "ok" --> N["Continue with next record"]
  G --> O["Container commits offset after the batch"]
  H --> O
  I --> O
  N --> O
```

## 8. Where each guarantee comes from

| Property | Mechanism | What breaks it |
|---|---|---|
| No change is lost | The log is durable; the connector saves its position only after Kafka acknowledges the events; the consumer commits offsets only after applying | Source log purged before the connector read it; topic data deleted before consumption |
| Per-row order | Key is the PK, so one partition, one consumer thread per partition | Changing the partition count; a table without a PK |
| Duplicates are harmless | Conditional write: apply only if position is newer | Comparing positions across different log lineages (slot recreated, restored backup) |
| Deleted rows stay deleted | Tombstone with position | Purging tombstones while replays can still occur |
| Bad data cannot wedge a partition | Non-retryable errors go to the DLQ | A failing DLQ (then it deliberately retries rather than skipping) |
| Undecodable data is detected, not guessed | Strict schema decoding via the registry | Registry unavailable for ids not yet cached |

## 9. Design principles worth saying out loud

1. **Push idempotency into the store.** One atomic conditional write beats application-side checks, locks
   or "exactly-once" machinery.
2. **Order by log position, not time.**
3. **Keep the control plane stateless.** Kafka Connect already persists what matters.
4. **Fail loudly on what you cannot represent** (truncate, missing key). Silent skipping creates silent
   divergence, which is worse than an outage.
5. **Every retry loop is bounded**, and every bound ends in a human-visible signal.
6. **Secrets travel by reference.**
7. **Do not fix the source's problems by endangering the source.** Hence `max_slot_wal_keep_size`.

## 10. What production would change

| Area | This demo | Production |
|---|---|---|
| Kafka | 1 broker, RF=1 | 3 or more brokers across zones, RF=3, `min.insync.replicas=2`, producers `acks=all`, unclean leader election off |
| Kafka Connect | 1 worker | 3 or more workers in distributed mode (tasks fail over), separate from brokers |
| Security | Plaintext, no auth | TLS everywhere, SASL/mTLS, Kafka ACLs per principal, authn/authz on our API |
| Secrets | Environment variables | Secrets manager config provider with rotation |
| Registry | Single instance, no compatibility rule | HA, global `BACKWARD` (or `FULL`) rule, artifacts protected |
| Source databases | Local containers | Capture from a replica where possible; read-only user; slot lag alerts |
| State store | In memory | Durable, transactional (M2) |
| Observability | Metrics endpoint only | Dashboards plus alerts (list in `02-failure-modes.md`), traces, runbooks |
| Delivery | Compose | Kubernetes with an operator such as Strimzi, or a managed service, with GitOps for connector configs |
