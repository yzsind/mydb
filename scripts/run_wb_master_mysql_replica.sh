#!/usr/bin/env bash
# End-to-end wodenbase master → MySQL 8.0 replica consistency: turn on wodenbase's
# binlog source, point a fresh MySQL 8.0 at it as a replica, run a workload,
# stop, compare per-table checksums.
#
# Requires:
#   * docker (MySQL 8.0)
#   * cargo + a built wodenbase binary
#
# Knobs:
#   MYSQL_IMAGE        — docker image for the replica (mysql:8.0)
#   WB_PORT          — local wodenbase port acting as master (33309)
#   MYSQL_PORT         — exposed MySQL replica port (33310)
#   WB_DATA_DIR      — fresh data dir (auto: /tmp/mydb/as-master-data-$$)
#   ROWS_PER_TABLE     — rows inserted into each test table (1000)
#
# Exit code: 0 only after applied progress and complete typed rows match.

set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT_DIR/scripts/_docker_test.sh"
cd "$ROOT_DIR"

mkdir -p /tmp/mydb
export TMPDIR=/tmp/mydb

MYSQL_IMAGE="${MYSQL_IMAGE:-mysql:8.0.46}"
WB_PORT="${WB_PORT:-33309}"
MYSQL_PORT="${MYSQL_PORT:-33310}"
MYSQL_ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD:-wodenbase}"
wb_container_init "wodenbase-as-master-replica" "${CONTAINER:-}"
ROWS_PER_TABLE="${ROWS_PER_TABLE:-1000}"
wb_source_network

WB_PID=""

cleanup() {
  set +e
  if [[ -n "${WB_PID}" ]]; then
    wb_stop_native "$WB_PID"
  fi
  wb_container_cleanup
  wb_test_data_cleanup
}
trap cleanup EXIT
wb_test_data_init
wb_assert_ports_free "$WB_PORT" "$MYSQL_PORT"

WB_BINARY="${WB_BINARY:-$ROOT_DIR/target/release/wodenbase}"
[[ -x "$WB_BINARY" ]] || { echo "Build wodenbase or set WB_BINARY to a built executable" >&2; exit 2; }

echo ">>> launching wodenbase master on ${WB_PORT} (data=${WB_DATA_DIR}, binlog ON)"
mkdir -p "${WB_DATA_DIR}"
WB_DATA_DIR="${WB_DATA_DIR}" \
WB_LOG_BIN=1 \
WB_SERVER_ID=1 \
WB_BINLOG_CHECKSUM=CRC32 \
WB_ROOT_PASSWORD="${WB_ROOT_PASSWORD:-root}" "$WB_BINARY" --host "${WB_BIND_HOST:-127.0.0.1}" --port "${WB_PORT}" --data-dir "${WB_DATA_DIR}" &
WB_PID=$!

echo ">>> waiting for wodenbase to accept connections"
wb_wait_native "$WB_PORT" "$WB_PID"

echo ">>> bootstrapping test schema + repl user"
mysql -h127.0.0.1 -P"${WB_PORT}" -uroot -p"${WB_ROOT_PASSWORD:-root}" <<SQL
CREATE USER 'replication_check'@'%' IDENTIFIED WITH mysql_native_password BY 'local-replication-check';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'replication_check'@'%';
CREATE DATABASE IF NOT EXISTS appdb;
USE appdb;
CREATE TABLE users (
  id INT PRIMARY KEY,
  name VARCHAR(64) NOT NULL,
  email VARCHAR(128),
  created DATETIME(3) NOT NULL,
  balance DECIMAL(10,2) NOT NULL
);
CREATE TABLE orders (
  id INT PRIMARY KEY,
  user_id INT NOT NULL,
  amount DECIMAL(10,2) NOT NULL,
  placed TIMESTAMP(3) NOT NULL
);
SQL

echo ">>> launching MySQL replica on ${MYSQL_PORT}"
wb_container_run \
  -e MYSQL_ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD}" \
  "${MYSQL_NETWORK[@]}" \
  -d "${MYSQL_IMAGE}" \
  --server-id=2 \
  --port="$MYSQL_CONTAINER_PORT" \
  --bind-address="$MYSQL_CONTAINER_BIND" \
  --log-bin=mysql-bin \
  --binlog-format=ROW \
  --gtid-mode=ON \
  --enforce-gtid-consistency=ON \
  --skip-replica-start \
  >/dev/null

echo ">>> waiting for MySQL replica to come up"
wb_container_wait "${MYSQL_READY_ATTEMPTS:-90}" "$MYSQL_CONTAINER_PORT"

# Docker Desktop routes to host loopback; Linux uses isolated loopback host networking.

echo ">>> pointing MySQL replica at wodenbase master"
docker exec -i "${CONTAINER}" mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" <<SQL
CHANGE REPLICATION SOURCE TO
  SOURCE_HOST='${WB_HOST_FROM_DOCKER}',
  SOURCE_PORT=${WB_PORT},
  SOURCE_USER='replication_check',
  SOURCE_PASSWORD='local-replication-check',
  SOURCE_AUTO_POSITION=1;
START REPLICA;
SQL

echo ">>> inserting ${ROWS_PER_TABLE} rows into each table"
SQL_BLOCK=""
for i in $(seq 1 "${ROWS_PER_TABLE}"); do
  SQL_BLOCK+="INSERT INTO appdb.users VALUES (${i}, 'user${i}', 'user${i}@example.com', NOW(3), ${i}.50);"
  SQL_BLOCK+="INSERT INTO appdb.orders VALUES (${i}, ${i}, ${i}.25, NOW(3));"
  if (( i % 100 == 0 )); then
    echo "${SQL_BLOCK}" | mysql -h127.0.0.1 -P"${WB_PORT}" -uroot -p"${WB_ROOT_PASSWORD:-root}"
    SQL_BLOCK=""
  fi
done
[[ -n "${SQL_BLOCK}" ]] && echo "${SQL_BLOCK}" | mysql -h127.0.0.1 -P"${WB_PORT}" -uroot -p"${WB_ROOT_PASSWORD:-root}"

echo ">>> verifying applied progress and complete typed rows"
export MYSQL_ROOT_PASSWORD WB_ROOT_PASSWORD="${WB_ROOT_PASSWORD:-root}"
python3 "$ROOT_DIR/scripts/replication_check.py" \
  --source-port "${WB_PORT}" --source-password-env WB_ROOT_PASSWORD \
  --replica-port "${MYSQL_PORT}" --replica-password-env MYSQL_ROOT_PASSWORD \
  --database appdb --timeout "${CATCHUP_TIMEOUT_S:-300}"
