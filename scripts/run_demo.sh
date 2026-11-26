#!/bin/bash
set -e
cd "$(dirname "$0")/.."

echo "Жду начальную загрузку трех счетов в Iceberg"
for i in $(seq 1 60); do
    count=$(docker exec p2-trino trino --execute "SELECT count(*) FROM scd.dim.accounts" 2>/dev/null | tr -d '"\n' || true)
    if [ "$count" -ge 3 ] 2>/dev/null; then break; fi
    sleep 5
done
[ "$count" -ge 3 ] 2>/dev/null || { echo "Начальные строки не появились, смотри docker logs p2-spark"; exit 1; }

docker exec p2-pg-src psql -U postgres -d shop -c \
    "UPDATE public.accounts SET owner_name='ИП Соколов', changed_at='2026-03-01T00:00:00Z' WHERE account_id=1002"
sleep 8
docker exec p2-pg-src psql -U postgres -d shop -c \
    "INSERT INTO public.accounts VALUES (1004, 'ООО Юг', 'активен', '2026-03-15T00:00:00Z')
     ON CONFLICT (account_id) DO UPDATE SET owner_name=EXCLUDED.owner_name, status=EXCLUDED.status, changed_at=EXCLUDED.changed_at"
sleep 8
docker exec p2-pg-src psql -U postgres -d shop -c \
    "UPDATE public.accounts SET status='закрыт', changed_at='2026-04-01T00:00:00Z' WHERE account_id=1001"
sleep 10
docker exec -i p2-trino trino < sql/gold.sql
bash scripts/verify.sh
