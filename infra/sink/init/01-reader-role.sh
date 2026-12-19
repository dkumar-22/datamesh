#!/bin/bash
# Creates the read-only role the query API uses. Runs once, on first start of the sink database.
#
# Defence in depth for an endpoint that accepts SQL: the guarantee comes from the DATABASE, not from
# filtering the SQL text. The role can only SELECT from the typed views in schema "dm". It has no access
# to the raw tables (dm_raw), the catalog (dm_meta) or any write privilege, its sessions are read-only,
# and every statement is time-limited.
set -euo pipefail

: "${READER_DB_PASSWORD:?READER_DB_PASSWORD is required}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -v reader_pw="$READER_DB_PASSWORD" -v owner="$POSTGRES_USER" -v dbname="$POSTGRES_DB" <<'SQL'
CREATE ROLE datamesh_reader LOGIN PASSWORD :'reader_pw'
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION CONNECTION LIMIT 20;

-- Sessions of this role are read-only, bounded in time, and resolve unqualified names in "dm" only.
ALTER ROLE datamesh_reader SET default_transaction_read_only = on;
ALTER ROLE datamesh_reader SET statement_timeout = '15s';
ALTER ROLE datamesh_reader SET idle_in_transaction_session_timeout = '30s';
ALTER ROLE datamesh_reader SET search_path = dm;

-- Schemas are created by the application's schema script; create dm now so privileges can attach to it.
CREATE SCHEMA IF NOT EXISTS dm;
REVOKE ALL ON DATABASE :"dbname" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"dbname" TO datamesh_reader;
GRANT USAGE ON SCHEMA dm TO datamesh_reader;

-- Views are created later by the application user; grant SELECT on each automatically.
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner" IN SCHEMA dm GRANT SELECT ON TABLES TO datamesh_reader;
SQL
