-- DataMesh metadata catalog and materialisation layer.
-- Idempotent: safe to run on every start.
--
--   dm_meta  catalog: datasets, schema versions, pending drift, sync checkpoints
--   dm_raw   one table per dataset: latest state per row, as JSONB, ordered by log position
--   dm       one typed view per dataset, derived from the current schema version

CREATE SCHEMA IF NOT EXISTS dm_meta;
CREATE SCHEMA IF NOT EXISTS dm_raw;
CREATE SCHEMA IF NOT EXISTS dm;

CREATE TABLE IF NOT EXISTS dm_meta.dataset (
    dataset_id   text PRIMARY KEY CHECK (dataset_id ~ '^[a-z][a-z0-9_]{0,62}$'),
    source_id    text        NOT NULL,
    source_table text        NOT NULL,
    state        text        NOT NULL DEFAULT 'ACTIVE' CHECK (state IN ('ACTIVE', 'SCHEMA_DRIFT')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source_id, source_table)
);

CREATE TABLE IF NOT EXISTS dm_meta.schema_version (
    dataset_id text        NOT NULL REFERENCES dm_meta.dataset ON DELETE CASCADE,
    version    int         NOT NULL CHECK (version >= 1),
    columns    jsonb       NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset_id, version)
);

-- At most one held breaking change per dataset. A newer observation replaces the older one.
CREATE TABLE IF NOT EXISTS dm_meta.schema_drift (
    dataset_id  text PRIMARY KEY REFERENCES dm_meta.dataset ON DELETE CASCADE,
    version     int         NOT NULL,
    columns     jsonb       NOT NULL,
    reason      text        NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now()
);

-- Per (source, table) sync progress. Snapshot completion is derived from the stream itself
-- (op = 'r' events carry source.snapshot), this records what the sink has seen.
CREATE TABLE IF NOT EXISTS dm_meta.checkpoint (
    dataset_id      text PRIMARY KEY REFERENCES dm_meta.dataset ON DELETE CASCADE,
    phase           text        NOT NULL CHECK (phase IN ('SNAPSHOT', 'STREAMING')),
    events_applied  bigint      NOT NULL DEFAULT 0,
    last_major      bigint,
    last_minor      bigint,
    last_tiebreak   bigint,
    updated_at      timestamptz NOT NULL DEFAULT now()
);
