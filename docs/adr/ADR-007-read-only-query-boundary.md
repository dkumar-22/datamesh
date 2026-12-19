# ADR-007: The database role is the query security boundary

**Status:** Accepted

## Context

DataMesh offers ad-hoc SQL over the materialised data. The usual approach is to parse or filter the SQL text
and reject anything that is not a SELECT. Filters are bypassable (comments, CTEs that write, functions with
side effects, extension calls), so their guarantee is only as strong as the filter's coverage.

The full design called for Apache Calcite federation with pushdown to the sources. It could not be resolved in
the build environment (Maven Central blocked), and because every source already lands in one PostgreSQL,
cross-source joins are plain SQL there.

## Decision

- Queries run as `datamesh_reader`: not a superuser, `default_transaction_read_only`, `USAGE` on schema `dm`
  and `SELECT` on its views only (default privileges cover new views). It cannot see raw tables or the
  catalog.
- The service does **not** inspect SQL text. It adds defence in depth: a read-only transaction that is rolled
  back, a client-side JDBC query timeout, `setMaxRows(max + 1)` to detect and flag truncation, and a SQL
  length cap.
- Errors map by SQLSTATE to honest HTTP codes (4xx for bad SQL, 408 for cancellation, 503 for
  unavailability).
- Calcite federation is deferred and documented as not built.

## Consequences

- Attack-tested on PostgreSQL 16: INSERT, UPDATE, DDL, `COPY ... PROGRAM`, `pg_read_file`,
  `CREATE EXTENSION`, `SET ROLE` and `ALTER ROLE` are refused.
- Testing showed that the role's `statement_timeout` is only a default and a session can reset it, so the
  service's client-side timeout is required. A cluster-level cap or a pooler is the production answer.
- Expensive queries can still use database CPU. A read replica and per-role connection limits are the next step.
- The endpoint is unauthenticated like the rest of the API. Authentication would limit who can ask; it would
  not replace the role.
- Live pushdown to non-materialised sources is not available. Queries are only as fresh as the sync; the
  dataset listing exposes freshness.
