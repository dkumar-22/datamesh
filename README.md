# DataMesh: distributed data integration platform

A platform that continuously captures changes from heterogeneous databases and (in later milestones)
answers federated SQL across them. **This repository is Milestone 1: the CDC foundation.**

```
PostgreSQL / MySQL --> Debezium --> Kafka (+ schema registry) --> idempotent consumer --> state store
                          ^                                              |
                  Source Connector Manager (REST) + watchdog        DLQ, replay, metrics
```

| Milestone | Scope | Status |
|---|---|---|
| **1. CDC foundation** | Register PostgreSQL/MySQL sources, Debezium capture, Kafka + Avro/registry, idempotent apply, self-healing, DLQ, replay, metrics | **This repo** |
| 2. Materialisation | Durable transactional store, metadata catalog, snapshot + incremental sync, checkpointing | Planned |
| 3. Federated SQL | Apache Calcite, connector abstraction, pushdown, cross-source joins | Planned |
| 4. Distributed execution | Workers, backpressure, failure recovery, load tests | Planned (stretch) |

## Read these in order

1. [`docs/01-architecture.md`](docs/01-architecture.md): what the system does and how data flows.
2. [`docs/adr/`](docs/adr/): the five decisions (Context, Decision, Consequences).
3. [`docs/02-failure-modes.md`](docs/02-failure-modes.md): what fails, how it is handled, drills to run.

## Quickstart

Requirements: Docker with Compose, JDK 21, Maven.

```bash
cp .env.example .env            # then change the four passwords
scripts/demo.sh up              # Postgres, MySQL, Kafka, schema registry, Kafka Connect
mvn spring-boot:run             # in a second terminal: the DataMesh application on :8080
scripts/demo.sh register        # registers pg_crm and mysql_shop through the API
scripts/demo.sh status          # both should become RUNNING
scripts/demo.sh changes         # inserts, updates and deletes in both databases
scripts/demo.sh metrics         # datamesh_cdc_events_total{result="applied"} should grow
scripts/demo.sh registry-rule   # optional hardening: reject incompatible schema changes
mvn test                        # unit tests
```

Expected: 3 customers and 3 orders arrive as snapshot events (6 `applied`), then every change from
`changes` shows up. Run `scripts/demo.sh changes` twice and watch nothing break.

API: `POST/GET /api/sources`, `GET /api/sources/{id}`, `POST /api/sources/{id}/(restart|pause|resume)`,
`DELETE /api/sources/{id}`, `POST /api/admin/replay`. Metrics: `/actuator/prometheus`.

## What is verified, and what is not

I could not download Java dependencies or run containers in the environment where this was written, so
verification is split honestly:

| Part | How it was checked |
|---|---|
| Pure core (`io.datamesh.cdc`, config factory, source validation, restart policy) | **Compiled with `javac -Xlint:all` and 43 unit tests run: all pass.** Tests were also shown to fail when the ordering rule is deliberately broken (mutation check). |
| `docker-compose.yml` | Validated with `docker compose config`; fails fast if `.env` is missing. Not started. |
| Shell scripts | `bash -n` syntax check only. |
| Debezium / Apicurio / Kafka setting names | Checked against the Debezium 3.8 docs and Kafka/Apicurio docs. |
| **Spring layer** (REST API, watchdog, consumer, replay, DLQ) | Syntax-checked with `javac`; every unresolved name was a third-party library, none from this project. **Not compiled with Maven; never run.** |
| **The whole stack end to end** | **Never run.** |

So expect to fix small things on first run. This checklist covers where I would look first:

1. **Image tags exist:** `quay.io/debezium/connect:3.8`, `apicurio/apicurio-registry:3.2.5`,
   `apache/kafka:4.0.0`. Run `docker compose pull`.
2. **Maven resolves** Spring Boot `3.5.6` and `apicurio-registry-serdes-avro-serde` `2.6.5.Final`. If not, bump
   to the nearest published version in `pom.xml` (it is one property for Apicurio).
3. **Registry starts:** `docker compose logs apicurio`. The storage variables
   (`APICURIO_STORAGE_KIND`, `APICURIO_KAFKASQL_BOOTSTRAP_SERVERS`) follow the Apicurio 3 docs.
4. **Connectors reach RUNNING:** `scripts/demo.sh status`. If a connector fails, read its trace with
   `curl localhost:8083/connectors/dm-pg_crm/status`.
5. **Consumer decodes:** the converter (in `DebeziumConfigFactory`) and the deserializer (in
   `application.yml`) must agree on the wire format. The converter property `apicurio.use-id` is spelled as
   in Debezium's docs; the deserializer uses `apicurio.registry.use-id`. If decoding fails, this is the first
   suspect, and failures land in `datamesh-cdc-dlq`.

## Layout

```
src/main/java/io/datamesh/
  cdc/         pure core: Position, ChangeEvent, EnvelopeMapper, IdempotentApplier, StateStore
  connector/   SourceDefinition, DebeziumConfigFactory, RestartPolicy (pure) + Connect client, service, watchdog
  consumer/    Kafka listener, Avro conversion, pointer DLQ publisher
  replay/      offset rewind service and endpoint
  api/         REST controller and error mapping
  config/      properties and beans (error-handling policy lives here)
infra/         database init scripts (least-privilege users, publication, demo tables)
docs/          architecture, ADRs, failure modes
scripts/demo.sh
```

## Design in one paragraph

Read each database's commit log with Debezium. Key every event by primary key so a row's changes stay in
order. Deliver at-least-once, and make the sink idempotent with a conditional write that only accepts an event
whose **log position** is newer than the stored one. Keep deletes as positioned tombstones. Compact the
topics so state can always be rebuilt. Send unprocessable records to a pointer DLQ but never skip silently.
Heal connectors with bounded, backed-off restarts. Keep the control plane stateless and secrets by reference.
