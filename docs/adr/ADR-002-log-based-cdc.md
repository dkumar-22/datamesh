# ADR-002: Log-based CDC with Debezium

**Status:** Accepted

## Context

We need to learn about every insert, update and delete in a source database and ship it reliably.
Options:

| Option | Problem |
|---|---|
| **Polling** (`WHERE updated_at > ?`) | Misses deletes, misses rows changed twice between polls, needs an indexed timestamp on every table, loads the database repeatedly, and clock/transaction-commit ordering makes the "high-water mark" subtly wrong. |
| **Triggers** writing to an audit table | Adds write latency and failure modes inside every business transaction, and must be installed and maintained per table. |
| **Dual writes** (application writes to DB and to Kafka) | The two writes cannot be made atomic. A crash between them silently diverges the systems. |
| **Log-based CDC** | Reads the database's own commit log, which already contains every committed change in commit order. No application change, no extra load on the tables, includes deletes. |

## Decision

Use **Debezium** (running in Kafka Connect) to read PostgreSQL's WAL (logical decoding via `pgoutput`) and
MySQL's binlog (ROW format), and publish one Kafka record per row change.

Operational choices that follow from this:

- One connector per source, one task per connector (a log is read by one ordered reader).
- Initial snapshot, then stream from the exact position the snapshot started at.
- PostgreSQL: a **DBA pre-creates the publication** and the connector user holds only `REPLICATION` plus
  `SELECT` on the captured tables (least privilege). Setting `datamesh.connect.auto-create-publication=true`
  trades that for convenience.
- `REPLICA IDENTITY FULL` on captured Postgres tables so updates and deletes carry the complete old row.
- `max_slot_wal_keep_size` set on Postgres so an abandoned slot cannot fill the source's disk.

## Consequences

- Delivery from Debezium to Kafka is **at-least-once**: after a crash the connector resumes from its last
  committed offset and may re-emit events. Consumers must tolerate duplicates (see ADR-003).
- The source database now has a long-lived dependency on us: a stalled connector makes PostgreSQL retain WAL
  and MySQL need its binlogs kept. This needs monitoring and a runbook (see `docs/02-failure-modes.md`).
- Tables need a primary key (or `message.key.columns`); otherwise per-row ordering is impossible.
- `TRUNCATE` is not reliably represented (a DDL statement in MySQL; typically skipped by default in
  PostgreSQL). Documented as a known gap; remedy is a re-snapshot.
- Debezium is a mature, widely deployed component. Choosing it is a *build-vs-buy* decision: the
  engineering value in this project is in what is built around it, not in reimplementing log parsing.
