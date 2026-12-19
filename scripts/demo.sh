#!/usr/bin/env bash
# Helper for the Milestone 1 demo. Usage: scripts/demo.sh <command>
#
#   up         start Postgres, MySQL, Kafka, schema registry, Kafka Connect
#   register   register both sources through the DataMesh API (app must be running on :8080)
#   status     show connector status for every source
#   changes    generate inserts / updates / deletes in both databases
#   topics     list Kafka topics
#   metrics    show the CDC counters from the app
#   registry-rule  make the schema registry reject incompatible schema changes (BACKWARD)
#   down       stop everything (keeps data); use "down -v" to also wipe volumes
set -euo pipefail
cd "$(dirname "$0")/.."

API=${DATAMESH_API:-http://localhost:8080}

need_env() {
  [[ -f .env ]] || { echo "Missing .env. Run: cp .env.example .env  (then edit the passwords)"; exit 1; }
  set -a; source .env; set +a
}

case "${1:-}" in
  up)
    need_env
    docker compose up -d --wait
    echo "Infrastructure is up. Start the app with: mvn spring-boot:run"
    ;;

  register)
    curl -fsS -X POST "$API/api/sources" -H 'Content-Type: application/json' -d '{
      "id": "pg_crm", "type": "POSTGRES", "host": "postgres", "port": 5432, "database": "crm",
      "username": "debezium", "passwordEnvVar": "DM_PG_PASSWORD", "tables": ["public.customers"]
    }'; echo
    curl -fsS -X POST "$API/api/sources" -H 'Content-Type: application/json' -d '{
      "id": "mysql_shop", "type": "MYSQL", "host": "mysql", "port": 3306, "database": "shop",
      "username": "debezium", "passwordEnvVar": "DM_MYSQL_PASSWORD", "tables": ["shop.orders"]
    }'; echo
    ;;

  status)
    curl -fsS "$API/api/sources"; echo
    ;;

  changes)
    need_env
    docker compose exec -T postgres psql -U crm_admin -d crm -v ON_ERROR_STOP=1 <<'SQL'
INSERT INTO customers (customer_name, email) VALUES ('Dev Patel', 'dev@example.com');
UPDATE customers SET customer_name = 'Asha Rao-Menon' WHERE customer_id = 1;
DELETE FROM customers WHERE customer_id = 3;
SQL
    docker compose exec -T mysql mysql -uroot -p"$MYSQL_ROOT_PASSWORD" shop <<'SQL'
INSERT INTO orders (customer_id, amount, status) VALUES (4, 42.00, 'NEW');
UPDATE orders SET status = 'PAID' WHERE order_id = 2;
DELETE FROM orders WHERE order_id = 3;
SQL
    echo "Changes written to both databases."
    ;;

  topics)
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
    ;;

  metrics)
    curl -fsS "$API/actuator/prometheus" | grep -E '^datamesh_' || echo "(no datamesh metrics yet)"
    ;;

  registry-rule)
    # Hardening step: make the registry REJECT incompatible schema changes (e.g. dropping or renaming a
    # column). Without a rule the registry accepts anything. Uses the registry's v2 admin API; if your
    # registry version answers differently, check its docs for the "global COMPATIBILITY rule".
    curl -fsS -X POST "${REGISTRY_URL:-http://localhost:8081}/apis/registry/v2/admin/rules" \
      -H 'Content-Type: application/json' -d '{"type":"COMPATIBILITY","config":"BACKWARD"}'
    echo "Global compatibility rule set to BACKWARD."
    ;;

  down)
    shift
    docker compose down "$@"
    ;;

  *)
    sed -n '2,12p' "$0"
    exit 1
    ;;
esac
