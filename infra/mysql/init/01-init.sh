#!/bin/bash
# Runs once, on first start of an empty MySQL volume.
# Creates the demo table and a least-privilege user for Debezium.
set -eo pipefail

mysql -uroot -p"$MYSQL_ROOT_PASSWORD" shop <<SQL

CREATE TABLE orders (
    order_id     BIGINT AUTO_INCREMENT PRIMARY KEY,
    customer_id  INT           NOT NULL,
    amount       DECIMAL(12,2) NOT NULL,
    status       VARCHAR(20)   NOT NULL DEFAULT 'NEW',
    created_at   TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- mysql_native_password avoids a TLS/RSA key exchange for the demo's plaintext connection.
-- (MySQL 8.4 disables that plugin by default, which is why the demo pins mysql:8.0.)
CREATE USER 'debezium'@'%' IDENTIFIED WITH mysql_native_password BY '${DBZ_MYSQL_PASSWORD}';

-- Exactly the privileges Debezium's MySQL connector documents: read data for the snapshot, flush/lock
-- briefly for a consistent snapshot, and read the binlog like a replica. No write access to anything.
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;

INSERT INTO orders (customer_id, amount, status) VALUES
    (1, 1250.00, 'PAID'),
    (1,   99.99, 'NEW'),
    (2,  310.50, 'SHIPPED');
SQL
