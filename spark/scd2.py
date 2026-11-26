"""CDC из PostgreSQL -> Bronze с событиями + Silver с историей SCD Type 2."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import coalesce, col, concat_ws, from_json, to_json, to_timestamp, when
from pyspark.sql.types import LongType, StringType, StructField, StructType

TOPIC = "cdc.public.accounts"
TABLE_RAW = "scd.raw.account_events"
TABLE_DIM = "scd.dim.accounts"
STATUSES = ("активен", "заморожен", "закрыт")

ROW_SCHEMA = StructType([
    StructField("account_id", LongType(), True),
    StructField("owner_name", StringType(), True),
    StructField("status", StringType(), True),
    StructField("changed_at", StringType(), True),
])
SOURCE_SCHEMA = StructType([StructField("ts_ms", LongType(), True)])
PAYLOAD_SCHEMA = StructType([
    StructField("before", ROW_SCHEMA, True),
    StructField("after", ROW_SCHEMA, True),
    StructField("op", StringType(), True),
    StructField("ts_ms", LongType(), True),
    StructField("source", SOURCE_SCHEMA, True),
])

spark = (SparkSession.builder
         .appName("p2-accounts-scd2")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS scd.raw")
spark.sql("CREATE NAMESPACE IF NOT EXISTS scd.dim")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_RAW} (
        event_id STRING, account_id BIGINT, before_json STRING, after_json STRING,
        op STRING, changed_at TIMESTAMP, source_ts TIMESTAMP,
        kafka_partition INT, kafka_offset BIGINT
    ) USING iceberg
""")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_DIM} (
        account_id BIGINT, owner_name STRING, status STRING,
        valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN, event_id STRING
    ) USING iceberg
    TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='snappy')
""")

raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load())

events = (raw
          .selectExpr("CAST(value AS STRING) AS json", "partition", "offset")
          .select(from_json(col("json"), PAYLOAD_SCHEMA).alias("e"),
                  col("partition"), col("offset"))
          .filter(col("e.op").isNotNull())
          .select(
              concat_ws(":", col("partition"), col("offset"), col("e.op")).alias("event_id"),
              coalesce(col("e.after.account_id"), col("e.before.account_id")).alias("account_id"),
              coalesce(col("e.after.owner_name"), col("e.before.owner_name")).alias("owner_name"),
              coalesce(col("e.after.status"), col("e.before.status")).alias("status"),
              to_json(col("e.before")).alias("before_json"),
              to_json(col("e.after")).alias("after_json"),
              col("e.op").alias("op"),
              when(col("e.op") == "d", to_timestamp(col("e.ts_ms") / 1000))
                  .otherwise(coalesce(to_timestamp(col("e.after.changed_at")),
                                      to_timestamp(col("e.before.changed_at")),
                                      to_timestamp(col("e.ts_ms") / 1000)))
                  .alias("changed_at"),
              to_timestamp(col("e.source.ts_ms") / 1000).alias("source_ts"),
              col("partition").alias("kafka_partition"),
              col("offset").alias("kafka_offset"),
          ))


def apply_scd2(batch_df, epoch_id):
    rows = sorted(batch_df.collect(), key=lambda r: (r["changed_at"], r["kafka_offset"]))
    if not rows:
        return

    for row in rows:
        if row["account_id"] is None or row["changed_at"] is None:
            raise ValueError(f"CDC без account_id или changed_at: {row}")
        if row["op"] in ("c", "r", "u"):
            if not row["owner_name"] or row["status"] not in STATUSES:
                raise ValueError(f"CDC нарушает контракт счета: {row}")

    local = spark.createDataFrame(rows, schema=batch_df.schema)
    local.select("event_id", "account_id", "before_json", "after_json", "op",
                 "changed_at", "source_ts", "kafka_partition", "kafka_offset") \
         .writeTo(TABLE_RAW).append()

    for row in rows:
        one = spark.createDataFrame([row], schema=batch_df.schema)
        one.createOrReplaceTempView("cdc_event")

        if row["op"] in ("u", "d"):
            spark.sql(f"""
                MERGE INTO {TABLE_DIM} AS t
                USING cdc_event AS s
                ON t.account_id = s.account_id AND t.is_current = true
                   AND t.valid_from < s.changed_at
                WHEN MATCHED THEN UPDATE SET
                    t.valid_to = s.changed_at, t.is_current = false
            """)

        if row["op"] in ("c", "r", "u"):
            spark.sql(f"""
                MERGE INTO {TABLE_DIM} AS t
                USING cdc_event AS s
                ON t.account_id = s.account_id AND t.is_current = true
                WHEN NOT MATCHED THEN INSERT
                    (account_id, owner_name, status, valid_from, valid_to, is_current, event_id)
                VALUES
                    (s.account_id, s.owner_name, s.status,
                     s.changed_at, NULL, true, s.event_id)
            """)
    print(f"[scd2] batch {epoch_id}: сохранено событий {len(rows)}", flush=True)


query = (events.writeStream
         .foreachBatch(apply_scd2)
         .outputMode("append")
         .option("checkpointLocation", "/opt/spark/checkpoint")
         .trigger(processingTime="5 seconds")
         .start())
print("[scd2] поток запущен", flush=True)
query.awaitTermination()
