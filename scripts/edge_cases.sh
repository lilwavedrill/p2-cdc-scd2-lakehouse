#!/bin/bash
set -e
cd "$(dirname "$0")/.."
mkdir -p results

wait_for() {
    expected="$1"
    sql="$2"
    for i in $(seq 1 60); do
        value=$(docker exec p2-trino trino --execute "$sql" 2>/dev/null | tr -d '"\n' || true)
        [ "$value" = "$expected" ] && return 0
        sleep 5
    done
    echo "Не дождался '$expected' для: $sql" >&2
    return 1
}

echo "=== Повтор события ==="
docker exec p2-pg-src psql -U postgres -d shop -c \
    "UPDATE public.accounts SET owner_name='ИП Соколов', changed_at='2026-03-01T00:00:00Z' WHERE account_id=1002"
wait_for "7" "SELECT count(*) FROM scd.raw.account_events"

echo "=== Контракт запрещает неизвестный статус ==="
if docker exec p2-pg-src psql -U postgres -d shop -c \
    "INSERT INTO public.accounts VALUES (1006, 'ООО Ошибка', 'неизвестен', now())"; then
    echo "Ошибка: PostgreSQL принял неизвестный статус" >&2
    exit 1
else
    echo "ОК: неизвестный статус отклонен CHECK"
fi

echo "=== INSERT и UPDATE одного счета подряд ==="
docker exec p2-pg-src psql -U postgres -d shop -c \
    "BEGIN;
     INSERT INTO public.accounts VALUES (1005, 'ИП Быстрый', 'активен', '2026-05-01T00:00:00Z');
     UPDATE public.accounts SET status='заморожен', changed_at='2026-05-02T00:00:00Z' WHERE account_id=1005;
     COMMIT;"
wait_for "9" "SELECT count(*) FROM scd.raw.account_events"
wait_for "заморожен" "SELECT status FROM scd.dim.accounts WHERE account_id=1005 AND is_current"

echo "=== DELETE и tombstone ==="
docker exec p2-pg-src psql -U postgres -d shop -c "DELETE FROM public.accounts WHERE account_id=1005"
wait_for "10" "SELECT count(*) FROM scd.raw.account_events"
wait_for "0" "SELECT count(*) FROM scd.dim.accounts WHERE account_id=1005 AND is_current"
wait_for "0" "SELECT count(*) FROM scd.raw.account_events WHERE account_id IS NULL"

echo "=== Перезапуск Spark по checkpoint ==="
docker compose restart spark
sleep 45
wait_for "10" "SELECT count(*) FROM scd.raw.account_events"
wait_for "8" "SELECT count(*) FROM scd.dim.accounts"
wait_for "4" "SELECT count(*) FROM scd.dim.accounts WHERE is_current"

echo "=== Gold views ==="
docker exec -i p2-trino trino < sql/gold.sql
wait_for "4" "SELECT count(*) FROM scd.gold.accounts_current"

bash scripts/verify.sh
