# DataMesh: distributed data integration platform

Continuously captures changes from PostgreSQL and MySQL, moves them through Kafka with managed schemas,
applies them **idempotently** to a durable PostgreSQL copy with a schema catalog, and serves read-only SQL
over the result. A reconciler verifies the copy against the source.

```
PostgreSQL / MySQL -> Debezium -> Kafka (+ Apicurio) -> consumer -> sink PostgreSQL (raw JSONB + typed views + catalog)
                         ^                  |  bad data                        |                   |
          Connector Manager + watchdog      +-> DLQ pointer             /api/query (read-only role)  Reconciler (coordinator + workers)
```

| Milestone | Scope | Status |
|---|---|---|
| 1. CDC foundation | Source API, Debezium capture, Kafka + Avro/registry, idempotent apply, self-healing, DLQ, replay, metrics | Built |
| 2. Materialisation | Durable sink, metadata catalog, schema versioning and drift policy, typed views, checkpoints, bad-data versus outage handling | Built |
| 3. Query | Read-only query API with a least-privilege role and freshness listing. **Apache Calcite and live pushdown are not built.** Cross-source joins work as plain SQL because every source lands in one PostgreSQL | Partly built |
| 4. Distributed execution | Fragment coordinator (backpressure, retries, quarantine, timeouts, cancel) and a bucketed source-versus-sink reconciler. In-process workers; PostgreSQL upstreams only; no network transport or schedule | Built, narrower than first planned |

## Read these in order

1. [`docs/PRODUCT-GUIDE.md`](docs/PRODUCT-GUIDE.md): what it is, glossary, guarantees, case handbook, data model, API and verification status.
2. [`docs/01-architecture.md`](docs/01-architecture.md): technical reference and flows.
3. [`docs/adr/`](docs/adr/): the eight decisions (Context, Decision, Consequences).
4. [`docs/02-failure-modes.md`](docs/02-failure-modes.md): what fails, how it is handled, drills to run.

## Quickstart

Requirements: Docker with Compose, JDK 21, Maven.

```bash
cp .env.example .env            # then change all six passwords (no quotes, backslashes or $)
scripts/demo.sh up              # Postgres, MySQL, sink Postgres, Kafka, schema registry, Kafka Connect
set -a; . ./.env; set +a        # the app reads SINK_DB_PASSWORD and READER_DB_PASSWORD from its environment
mvn spring-boot:run             # in a second terminal: the DataMesh application on :8080
scripts/demo.sh register        # registers pg_crm and mysql_shop through the API
scripts/demo.sh status          # both should become RUNNING
scripts/demo.sh changes         # inserts, updates and deletes in both databases
curl -s localhost:8080/api/datasets
curl -s -X POST localhost:8080/api/query -H 'content-type: application/json' \
  -d '{"sql":"SELECT * FROM dm.\"pg_crm__public__customers\" LIMIT 10"}'
scripts/demo.sh metrics         # datamesh_cdc_events_total{result="applied"} should grow
mvn test                        # unit tests
```

The sink init script runs only on an empty volume. If you change `READER_DB_PASSWORD` later, run
`docker compose down -v` first (this deletes the sink data, which can be rebuilt by replay).

Expected: 3 customers and 3 orders arrive as snapshot events, then every change from `changes` shows up.
Run `scripts/demo.sh changes` twice and watch nothing break.

API: `POST/GET /api/sources`, `GET /api/sources/{id}`, `POST /api/sources/{id}/(restart|pause|resume)`,
`DELETE /api/sources/{id}`, `POST /api/admin/replay`, `GET /api/datasets`, `POST /api/query`, `POST /api/reconcile`.
Metrics: `/actuator/prometheus`. The API has no authentication yet (top security gap).

## What is verified, and what is not

The build environment had no access to Maven Central and no Docker daemon, so verification is split honestly:

| Part | How it was checked |
|---|---|
| Pure logic (cdc, catalog policy, JSON, classifier, checkpoints, query limits, coordinator, reconciler) | Compiled with `javac` and **155 unit tests run: all pass.** Concurrency tests were repeated 8 times with no flaky result. Ordering tests were also shown to fail when the rule is deliberately broken. |
| All SQL (conditional upsert, typed views, catalog, checkpoints, dataset listing, reader role) | **Executed on a real PostgreSQL 16**: ordering and tombstones, 8 parallel writers, schema lifecycle, and an attack test of the read-only role. This found and fixed a real bug (a view cannot change a column type in place). |
| `docker-compose.yml` | Validated with `docker compose config`; fails fast if `.env` is missing. Not started. |
| Shell scripts | `bash -n` syntax check only. |
| **Spring layer, Kafka consumer, JDBC classes, REST controllers** | Checked by `javac` with third-party libraries unresolved: no unresolved name belongs to this project. **Not compiled with Maven and never run.** |
| **The whole stack end to end** | **Never run.** |

So expect to fix small things on first run. Where I would look first:

1. **Image tags exist:** `quay.io/debezium/connect:3.8`, `apicurio/apicurio-registry:3.2.5`,
   `apache/kafka:4.0.0`, `postgres:16`. Run `docker compose pull`.
2. **Maven resolves** Spring Boot `3.5.6` and `apicurio-registry-serdes-avro-serde` `2.6.5.Final`. If not, bump
   to the nearest published version in `pom.xml`.
3. **Registry starts:** `docker compose logs apicurio`.
4. **Connectors reach RUNNING:** `scripts/demo.sh status`; otherwise `curl localhost:8083/connectors/dm-pg_crm/status`.
5. **Consumer decodes:** the converter (in `DebeziumConfigFactory`) and the deserializer (in `application.yml`)
   must agree on the wire format. Failures land in `datamesh-cdc-dlq`.
6. **Schema mapping reads real Avro:** `AvroSchemas` relies on the `connect.name` property that Debezium's
   Avro converter adds for logical types. If typed views show text columns, check this first.

## Layout

```
src/main/java/io/datamesh/
  cdc/         pure core: Position, ChangeEvent, EnvelopeMapper, IdempotentApplier, StateStore
  catalog/     schema tracker, drift policy, dataset naming, catalog repository (JDBC)
  sink/        SQL generation, JSON read/write, PostgresStateStore
  sync/        checkpoint tracker and scheduled flush
  connector/   SourceDefinition, DebeziumConfigFactory, RestartPolicy + Connect client, service, watchdog
  consumer/    Kafka listener, Avro conversion, failure classifier, pointer DLQ publisher
  query/       read-only query service and limits
  distrib/     fragment coordinator (pure JDK)
  reconcile/   bucketed source-versus-sink reconciler
  replay/      offset rewind service and endpoint
  api/         REST controllers and error mapping
  config/      properties and beans (error-handling policy lives here)
infra/         database init scripts (capture users, sink schema, read-only role)
docs/          product guide, architecture, ADRs, failure modes
scripts/demo.sh
```

## Design in one paragraph

Read each database's commit log with Debezium. Key every event by primary key so a row's changes stay in
order. Deliver at-least-once, and make the sink idempotent with a conditional write that only accepts an event
whose **log position** is newer than the stored one. Keep deletes as positioned tombstones. Store raw state as
JSONB and expose typed views, so a schema change never corrupts data. Retry infrastructure failures forever
without committing offsets, and send only bad data to a pointer DLQ. Make the database role, not the
application, the boundary for queries. Heal connectors with bounded, backed-off restarts. Keep the control
plane stateless and secrets by reference.
