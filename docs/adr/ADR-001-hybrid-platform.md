# ADR-001: Hybrid platform (live federation plus CDC-backed copies)

**Status:** Accepted

## Context

Data lives in PostgreSQL, MySQL, MongoDB, Kafka and REST APIs. Users want one SQL interface over all of it.
There are two fundamentally different ways to serve a query:

- **Federation:** send the query (or parts of it) to each source at query time. Always fresh, but latency is
  set by the slowest source, every query loads the production databases, and a source being down means the
  query fails.
- **Replication (CDC):** continuously copy changes into our own storage and query the copy. Fast and
  isolated from the sources, but the copy can lag and costs storage and operational effort.

Neither is right for every dataset. A hot, small, frequently queried table wants a copy. A huge, rarely
queried, must-be-fresh table wants federation.

## Decision

Build both and let the planner choose per dataset (and later per query): live federated reads **and**
CDC-backed materialised datasets, behind one SQL surface.

The CDC half (capture, transport, idempotent apply, materialisation) comes first. Live federation on
Apache Calcite is the second half; until it exists, cross-source queries run as plain SQL over the
materialised copies (ADR-007).

## Consequences

- Two hard engineering problems instead of one: *CDC correctness* (snapshot-to-stream, ordering, duplicates,
  schema change) and *federated planning* (pushdown, cost, cross-source joins).
- The planner needs an explicit **freshness policy**. A join between a live read and a lagging copy can return
  a combination of states that never existed at one instant. The federation layer must define and document this.
- More moving parts to run, secure and observe (Kafka, Connect, registry, plus the query engine).
- Risk of scope creep. Mitigation: the two halves are independently demonstrable, and distributed
  execution is a stretch goal behind a correct single-node engine.
