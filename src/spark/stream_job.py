#!/usr/bin/env python3
"""Spark Structured Streaming untuk PID-D-001: agregat windowed dan alert real-time.

Alur: Kafka (cnc.raw) -> parse JSON -> bersihkan -> dedup -> agregat per mesin
  - window 1 menit dan 10 menit: rata-rata dan maksimum getaran, suhu spindle, dan beban
  - alert real-time dari agregat 1 menit (tahan terhadap spike satu sampel)
Keluaran ditulis ke PostgreSQL (database dwh) lewat foreachBatch dengan upsert, sehingga Grafana bisa membacanya langsung:
  rt_agg(window_minutes, window_start, machine_id, ...) dan rt_alert(machine_id, alert_type, window_start, ...).

Pembersihan (data kotor dibedakan dari anomali nyata):
  - nilai di luar rentang fisik dijadikan NULL sehingga tidak ikut agregat (getaran 0-25 mm/s, suhu 0-150 C, beban 0-100 persen)
  - status dinormalisasi ke RUN/IDLE/DOWN
  - duplikat dibuang berdasarkan (device_id, seq, event_time) dalam batas watermark 2 menit
  - pesan lebih terlambat dari watermark tidak dihitung di sini, tetapi tetap ada di MongoDB dan dihitung ulang oleh ETL batch
Alert kritis getaran: rata-rata getaran 1 menit (data valid saja) di atas 7.1 mm/s. Satu spike tidak fisik tidak memicunya
karena sudah dibuang oleh aturan rentang fisik, dan spike yang masih di bawah 25 mm/s diredam oleh rata-rata 1 menit.
"""
import os
import time

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F, types as T

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "cnc.raw")
CHECKPOINT = os.getenv("SPARK_CHECKPOINT", "/checkpoints")
PG = dict(
    host=os.getenv("PG_HOST", "postgres"),
    port=int(os.getenv("PG_PORT", "5432")),
    dbname=os.getenv("PG_DB", "dwh"),
    user=os.getenv("PG_USER", "pid"),
    password=os.getenv("POSTGRES_PASSWORD", ""),
)
VIB_CRITICAL = float(os.getenv("VIB_CRITICAL", "7.1"))
TEMP_CRITICAL = float(os.getenv("TEMP_CRITICAL", "90"))

SCHEMA = T.StructType([
    T.StructField("device_id", T.StringType()),
    T.StructField("device_type", T.StringType()),
    T.StructField("machine_id", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("seq", T.LongType()),
    T.StructField("data", T.StructType([
        T.StructField("vibration_rms_mms", T.DoubleType()),
        T.StructField("peak_g", T.DoubleType()),
        T.StructField("spindle_temp_c", T.DoubleType()),
        T.StructField("rpm", T.DoubleType()),
        T.StructField("load_pct", T.DoubleType()),
        T.StructField("parts_count", T.LongType()),
        T.StructField("status", T.StringType()),
    ])),
])


def in_range(col, lo, hi):
    """Nilai di luar rentang fisik menjadi NULL (tidak ikut agregat)."""
    return F.when((col >= lo) & (col <= hi), col)


def build_clean(spark):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    msgs = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m")).select("m.*")
    msgs = msgs.where(F.col("device_id").isNotNull() & F.col("timestamp").isNotNull())
    msgs = msgs.withColumn("event_time", F.to_timestamp("timestamp"))
    d = F.col("data")
    status_up = F.upper(F.trim(d["status"]))
    return (
        msgs.where(F.col("event_time").isNotNull())
        .select(
            "device_id", "device_type", "machine_id", "seq", "event_time",
            in_range(d["vibration_rms_mms"], 0.0, 25.0).alias("vib"),
            in_range(d["spindle_temp_c"], 0.0, 150.0).alias("temp"),
            in_range(d["load_pct"], 0.0, 100.0).alias("load"),
            F.when(status_up.isin("RUN", "RUNNING"), "RUN")
            .when(status_up == "IDLE", "IDLE")
            .when(status_up.isin("DOWN", "STOPPED"), "DOWN")
            .alias("status"),
        )
        .withWatermark("event_time", "2 minutes")
        .dropDuplicates(["device_id", "seq", "event_time"])
    )


def windowed(clean, minutes):
    return (
        clean.where(F.col("device_type").isin("vibration", "spindle"))
        .groupBy(F.window("event_time", "%d minutes" % minutes).alias("w"), "machine_id")
        .agg(
            F.avg("vib").alias("vib_avg"), F.max("vib").alias("vib_max"),
            F.avg("temp").alias("temp_avg"), F.max("temp").alias("temp_max"),
            F.avg("load").alias("load_avg"), F.max("load").alias("load_max"),
            F.count(F.lit(1)).alias("n_msgs"),
        )
        .select(
            F.lit(minutes).alias("window_minutes"),
            F.col("w.start").alias("window_start"),
            "machine_id", "vib_avg", "vib_max", "temp_avg", "temp_max", "load_avg", "load_max", "n_msgs",
        )
    )


UPSERT_AGG = """
INSERT INTO rt_agg (window_minutes, window_start, machine_id, vib_avg, vib_max, temp_avg, temp_max, load_avg, load_max, n_msgs)
VALUES %s
ON CONFLICT (window_minutes, window_start, machine_id) DO UPDATE SET
  vib_avg = EXCLUDED.vib_avg, vib_max = EXCLUDED.vib_max, temp_avg = EXCLUDED.temp_avg, temp_max = EXCLUDED.temp_max,
  load_avg = EXCLUDED.load_avg, load_max = EXCLUDED.load_max, n_msgs = EXCLUDED.n_msgs
"""

UPSERT_ALERT = """
INSERT INTO rt_alert (machine_id, alert_type, window_start, severity, trigger_value, threshold, message)
VALUES %s
ON CONFLICT (machine_id, alert_type, window_start) DO UPDATE SET
  trigger_value = EXCLUDED.trigger_value, severity = EXCLUDED.severity, message = EXCLUDED.message
"""


def connect():
    for attempt in range(30):
        try:
            return psycopg2.connect(**PG)
        except psycopg2.OperationalError as e:
            print("menunggu PostgreSQL (%s)" % e, flush=True)
            time.sleep(2)
    raise SystemExit("PostgreSQL tidak tersedia")


def make_writer(minutes):
    def write(batch_df, batch_id):
        rows = batch_df.collect()
        if not rows:
            return
        agg_vals = [(r["window_minutes"], r["window_start"], r["machine_id"], r["vib_avg"], r["vib_max"],
                     r["temp_avg"], r["temp_max"], r["load_avg"], r["load_max"], r["n_msgs"]) for r in rows]
        alerts = []
        if minutes == 1:  # alert real-time hanya dari agregat 1 menit
            for r in rows:
                if r["vib_avg"] is not None and r["vib_avg"] > VIB_CRITICAL:
                    alerts.append((r["machine_id"], "vibration_critical", r["window_start"], "critical",
                                   r["vib_avg"], VIB_CRITICAL,
                                   "rata-rata getaran 1 menit %.2f mm/s melewati %.1f" % (r["vib_avg"], VIB_CRITICAL)))
                if r["temp_avg"] is not None and r["temp_avg"] > TEMP_CRITICAL:
                    alerts.append((r["machine_id"], "temp_critical", r["window_start"], "critical",
                                   r["temp_avg"], TEMP_CRITICAL,
                                   "rata-rata suhu spindle 1 menit %.1f C melewati %.0f" % (r["temp_avg"], TEMP_CRITICAL)))
        conn = connect()
        try:
            with conn, conn.cursor() as cur:
                execute_values(cur, UPSERT_AGG, agg_vals)
                if alerts:
                    execute_values(cur, UPSERT_ALERT, alerts)
        finally:
            conn.close()
        print("batch %s window=%dm baris=%d alert=%d" % (batch_id, minutes, len(rows), len(alerts)), flush=True)
    return write


def main():
    spark = (
        SparkSession.builder.appName("pid-cnc-streaming")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    clean = build_clean(spark)
    queries = []
    for minutes in (1, 10):
        q = (
            windowed(clean, minutes).writeStream.outputMode("update")
            .option("checkpointLocation", "%s/agg_%dm" % (CHECKPOINT, minutes))
            .trigger(processingTime="10 seconds")
            .foreachBatch(make_writer(minutes))
            .start()
        )
        queries.append(q)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
