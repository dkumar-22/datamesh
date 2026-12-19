# ADR-004: Stateless connector management over Kafka Connect, secrets by reference

**Status:** Accepted

## Context

The Source Connector Manager must register sources, report their health and recover failed connectors. It
could keep its own database of sources and statuses, or treat Kafka Connect as the source of truth.

It also needs database credentials for each source. Putting passwords into connector configs is common and
dangerous: Connect's REST API returns configs, its config topic stores them, and logs can capture them.

## Decision

**Stateless manager.** DataMesh stores no connector state. Kafka Connect already persists connector configs,
offsets and statuses in Kafka topics. The manager translates a `SourceDefinition` into a Connect config and
calls `PUT /connectors/{name}/config`, which is idempotent (create or update). Listing and status read
straight from Connect. DataMesh-owned connectors are recognised by the `dm-` name prefix.

**Secrets by reference.** A source definition carries `passwordEnvVar`, the *name* of an environment
variable on the Connect workers. The connector config contains `${env:NAME}`, resolved inside Connect by
Kafka's `EnvVarConfigProvider`. The validation rejects anything that is not an upper-case variable name, so
a real password pasted into that field is refused.

**Bounded self-healing.** A watchdog restarts failed tasks with exponential backoff, a cap on attempts and
a stability window before the budget resets. Past the cap it raises a metric and an error log for a human.

## Consequences

- No second source of truth to drift, nothing to back up, and the manager can be restarted or replicated
  freely. If the manager is down, **data keeps flowing**: only control operations are unavailable.
- Credentials never pass through our API, the Connect REST API or Kafka topics.
- The environment-variable provider is the simplest option, not the strongest. Production should use a
  secrets manager provider (for example Vault or Kubernetes secrets), with rotation.
- The manager has no authentication yet. Production needs authn/authz on `/api/**`, especially
  `/api/admin/replay`.
- Without our own store there is nowhere to attach richer metadata (owner, SLA, tags). The
  metadata catalog (ADR-006) addresses that, referencing connectors by name rather than duplicating their state.
