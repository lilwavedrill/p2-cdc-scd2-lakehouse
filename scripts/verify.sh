#!/bin/bash
set -e
cd "$(dirname "$0")/.."

run_sql() {
    docker exec p2-trino trino --output-format ALIGNED --execute "$1"
}

echo "=== Docker ==="
docker compose ps
echo "=== Источник PostgreSQL ==="
docker exec p2-pg-src psql -U postgres -d shop -c "SHOW wal_level"
docker exec p2-pg-src psql -U postgres -d shop -c "SELECT * FROM public.accounts ORDER BY account_id"
echo "=== Debezium ==="
curl -sS http://localhost:8083/connectors/accounts-connector/status
echo
echo "=== Вся история SCD2 ==="
run_sql "SELECT account_id, owner_name, status, valid_from, valid_to, is_current FROM scd.dim.accounts ORDER BY account_id, valid_from"
echo "=== Кто был владельцем и какой статус действовал 15 февраля ==="
run_sql "SELECT account_id, owner_name, status FROM scd.dim.accounts WHERE valid_from <= TIMESTAMP '2026-02-15 00:00:00' AND (valid_to > TIMESTAMP '2026-02-15 00:00:00' OR valid_to IS NULL) ORDER BY account_id"
echo "=== То же на 1 марта ==="
run_sql "SELECT account_id, owner_name, status FROM scd.dim.accounts WHERE valid_from <= TIMESTAMP '2026-03-01 00:00:00' AND (valid_to > TIMESTAMP '2026-03-01 00:00:00' OR valid_to IS NULL) ORDER BY account_id"
echo "=== Gold: текущее состояние ==="
run_sql "SELECT account_id, owner_name, status, valid_from FROM scd.gold.accounts_current ORDER BY account_id"
echo "=== CDC-события в Bronze ==="
run_sql "SELECT account_id, op, changed_at, kafka_partition, kafka_offset FROM scd.raw.account_events ORDER BY kafka_offset"
echo "=== Quality gates ==="
run_sql "SELECT (SELECT count(*) FROM scd.dim.accounts WHERE valid_to IS NOT NULL AND valid_from >= valid_to) AS bad_intervals, (SELECT count(*) FROM scd.raw.account_events WHERE account_id IS NULL OR changed_at IS NULL) AS bad_raw_rows"
run_sql "SELECT account_id, count(*) AS current_versions FROM scd.dim.accounts WHERE is_current GROUP BY account_id HAVING count(*) > 1"
echo "=== Снапшоты Iceberg ==="
run_sql "SELECT committed_at, snapshot_id, operation FROM scd.dim.\"accounts\$snapshots\" ORDER BY committed_at"
