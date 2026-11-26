# Практическая 2: CDC и история счетов в Lakehouse

Кривонос Никита Николаевич, БИВТ-24-АЭ-1.
Вариант 1 - CDC -> SCD -> Lakehouse.

Полный отчет - [отчет.md](отчет.md). Схема ниже, исходник для draw.io - [architecture.drawio](architecture.drawio).

![Архитектура](architecture.png)

## Итог

Собран рабочий поток:

```text
PostgreSQL -> WAL -> Debezium -> Kafka -> Spark -> Iceberg -> Trino
```

Что получилось в проверке:

- Bronze `scd.raw.account_events`: 10 CDC-событий;
- Silver `scd.dim.accounts`: 8 версий, 4 текущие строки;
- Gold `scd.gold.accounts_current` совпадает с PostgreSQL построчно;
- на 15.02 владелец 1002 - ИП Волков, на 01.03 - ИП Соколов;
- повтор события не создал лишнюю версию;
- DELETE и tombstone обработаны;
- после перезапуска Spark по checkpoint дублей нет;
- Time Travel возвращает исходные 3 строки;
- независимые проверки: 25/25 OK.

Доказательства лежат в `results/`:

- `results/assertions.txt` - все 25 проверок;
- `results/edge_cases.txt` - полный прогон граничных случаев;
- `results/final_verification.txt` - финальная проверка стенда;
- `results/time_travel.txt` - чтение прошлого снапшота;
- `results/sla.txt` - задержка последнего события.

## Как устроено

- PostgreSQL - источник счетов. Включен `wal_level=logical`, Debezium читает журнал, а не делает тяжелые SELECT по таблице.
- Kafka - буфер CDC-событий между источником и обработчиком.
- Spark Structured Streaming - читает топик микробатчами по 5 секунд.
- Bronze - append-only таблица с сырыми событиями, before/after, op и Kafka offset.
- Silver - SCD Type 2 с `valid_from`, `valid_to`, `is_current`.
- MinIO - Parquet-файлы Iceberg.
- Lakekeeper - REST Catalog и снапшоты.
- Trino - SQL, Gold views, проверка истории на дату и Time Travel.

Для истории берется `changed_at` из бизнес-строки. Для DELETE своей даты в строке нет, поэтому используется `ts_ms` события Debezium.

## Data Contract и качество

В PostgreSQL стоят `NOT NULL`, `CHECK` на статус и непустой владелец, `REPLICA IDENTITY FULL`. Spark проверяет схему события и пропускает служебный tombstone без `op`. В Trino проверяются пустые ключи, интервалы версий и число текущих строк на один счет.

Независимо проверено, что неизвестный статус не проходит дальше PostgreSQL.

## Как повторить

Нужен Docker. На маке у меня Docker через colima, VM 6 ГБ памяти и 80 ГБ диска.

```bash
cd p2
bash scripts/up.sh
```

Скрипт скачает jar-зависимости Spark и поднимет 8 контейнеров.

Основной сценарий:

```bash
bash scripts/run_demo.sh
```

Граничные случаи: повтор события, неизвестный статус, INSERT + UPDATE подряд, DELETE + tombstone, restart Spark:

```bash
bash scripts/edge_cases.sh
```

Проверка результата:

```bash
bash scripts/verify.sh
```

Init-контейнеры после настройки завершаются с кодом 0. Это нормально, они больше не нужны.

## Что где

- `architecture.drawio` - исходник схемы;
- `architecture.png` - схема для отчета;
- `docker-compose.yml` - весь стенд;
- `postgres/init.sql` - таблица счетов и начальные данные;
- `config/` - warehouse Lakekeeper и коннектор Debezium;
- `spark/scd2.py` - Bronze и SCD2;
- `spark/conf/` - настройки Spark и Iceberg;
- `sql/gold.sql` - Gold views;
- `scripts/` - запуск, демо, граничные случаи и проверка;
- `results/` - вывод проверок;
- `отчет.md` - полная форма отчета.

## Ограничения

Пример маленький, поэтому Spark делает MERGE почти по одному событию и создает много снапшотов Iceberg. Для большого потока надо группировать изменения крупнее, следить за Kafka lag, мелкими файлами и добавить мониторинг контракта.
