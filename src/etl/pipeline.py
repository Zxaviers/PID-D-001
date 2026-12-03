"""Pipeline ETL batch: MongoDB (data mentah) -> data quality -> fitur per jam, HI, RUL -> PostgreSQL star schema.

Dipanggil oleh DAG Airflow (src/dags/cnc_pipeline.py). Semua langkah idempoten (upsert), jadi aman diulang.
Memakai modul etl.dq, etl.features, etl.health.
"""
import os
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from pymongo import MongoClient

from etl import dq, features, health

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "pid")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "raw")
DWH_DSN = os.getenv("DWH_DSN", "postgresql://pid:pid_local@postgres:5432/dwh")
MASTER_HOST = os.getenv("MASTER_HOST", "mysql")
MASTER_PASSWORD = os.getenv("MYSQL_ROOT_PASSWORD", "mysql_local")
RECOMPUTE_HOURS = int(os.getenv("ETL_RECOMPUTE_HOURS", "3"))  # jam terakhir yang dihitung ulang tiap run (pesan terlambat)
MAX_DIRTY_PCT = float(os.getenv("ETL_MAX_DIRTY_PCT", "15"))
DQ_DDL = """CREATE TABLE IF NOT EXISTS dq_daily (
    day DATE NOT NULL, jenis VARCHAR(24) NOT NULL, tertangkap INTEGER NOT NULL, total_pesan INTEGER NOT NULL,
    PRIMARY KEY (day, jenis))"""


def _utc(ts):
    return ts.to_pydatetime() if isinstance(ts, pd.Timestamp) else ts


def _iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def _rows(df, cols):
    """DataFrame -> list of tuples dengan NaN/NaT menjadi None dan tipe numpy menjadi tipe Python."""
    sub = df[cols].astype(object).where(df[cols].notna(), None)
    return [tuple(v.item() if isinstance(v, np.generic) else v for v in r) for r in sub.itertuples(index=False, name=None)]


def time_key(ts):
    return int(ts.strftime("%Y%m%d%H"))


def connect():
    return psycopg2.connect(DWH_DSN)


def raw_collection():
    coll = MongoClient(MONGO_URI)[MONGO_DB][MONGO_COLLECTION]
    coll.create_index("timestamp")
    return coll


def extract(coll, t0, t1):
    """Dokumen mentah dengan event time [t0, t1), urut kedatangan (_id)."""
    cur = coll.find({"timestamp": {"$gte": _iso(t0), "$lt": _iso(t1)}}, {"_source": 0, "_ingested_at": 0}).sort("_id", 1)
    return list(cur)


def _load_dims(cur, machine_ids, hours):
    """Isi dimensi. Mesin dan perangkat dari MySQL master bila tersedia, jika tidak dari data yang teramati."""
    master = None
    try:
        import pymysql
        conn = pymysql.connect(host=MASTER_HOST, user="root", password=MASTER_PASSWORD, database="master", connect_timeout=5)
        with conn.cursor() as c:
            c.execute("SELECT machine_id, machine_type, install_date, service_interval_days, last_service_date FROM machines")
            machines = c.fetchall()
            c.execute("SELECT d.device_id, d.device_type, d.unit, dm.machine_id FROM devices d JOIN device_machine dm USING (device_id)")
            devices = c.fetchall()
            c.execute("SELECT sensor_type, valid_min, valid_max FROM thresholds")
            thr = {r[0]: (r[1], r[2]) for r in c.fetchall()}
        conn.close()
        master = (machines, devices, thr)
    except Exception as exc:  # master belum tersedia: tetap jalan dengan data teramati
        print("MySQL master tidak dipakai (%s); dim_machine dari data teramati" % exc, flush=True)
    if master:
        execute_values(cur, """INSERT INTO dim_machine (machine_id, machine_type, install_date, service_interval_days, last_service_date)
            VALUES %s ON CONFLICT (machine_id) DO UPDATE SET machine_type = EXCLUDED.machine_type, install_date = EXCLUDED.install_date,
            service_interval_days = EXCLUDED.service_interval_days, last_service_date = EXCLUDED.last_service_date""", master[0])
    execute_values(cur, "INSERT INTO dim_machine (machine_id) VALUES %s ON CONFLICT (machine_id) DO NOTHING", [(m,) for m in machine_ids])
    cur.execute("SELECT machine_id, machine_key FROM dim_machine")
    mk = dict(cur.fetchall())
    if master:
        tmap = {"vibration": "vibration", "spindle": "temperature"}
        rows = []
        for dev, dtype, unit, mach in master[1]:
            lo, hi = master[2].get(tmap.get(dtype), (None, None))
            if mach in mk:
                rows.append((dev, dtype, mk[mach], unit, lo, hi))
        execute_values(cur, """INSERT INTO dim_sensor (device_id, device_type, machine_key, unit, valid_min, valid_max) VALUES %s
            ON CONFLICT (device_id, machine_key) DO NOTHING""", rows)
    trows = [(time_key(h), h, h.date(), h.hour, h.weekday(), "weekend" if h.weekday() >= 5 else "weekday") for h in hours]
    execute_values(cur, """INSERT INTO dim_time (time_key, ts_hour, date, hour, day_of_week, day_type) VALUES %s
        ON CONFLICT (time_key) DO NOTHING""", trows)
    return mk


def etl_load(end=None):
    """Ekstrak, data quality, fitur per jam, HI, lalu muat dimensi dan fakta. Mengembalikan jam mulai yang diproses (ISO)."""
    end = (end or datetime.now(timezone.utc)).replace(minute=0, second=0, microsecond=0)  # hanya jam penuh
    coll = raw_collection()
    first = coll.find_one(sort=[("timestamp", 1)], projection={"timestamp": 1})
    if first is None:
        print("MongoDB kosong, tidak ada yang diproses", flush=True)
        return None
    earliest = datetime.strptime(first["timestamp"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    conn = connect()
    with conn, conn.cursor() as cur:
        cur.execute(DQ_DDL)
        cur.execute("SELECT MAX(t.ts_hour) FROM fact_machine_hourly f JOIN dim_time t USING (time_key)")
        last = cur.fetchone()[0]
    start = max(earliest, last - timedelta(hours=RECOMPUTE_HOURS)) if last else earliest
    start = start.replace(minute=0, second=0, microsecond=0)
    day = start.replace(hour=0)
    n_total = 0
    while day < end:
        t1 = min(day + timedelta(days=1), end)
        docs = extract(coll, day, day + timedelta(days=1))
        if docs:
            df = dq.flag_dirty(dq.load_messages(docs))
            rep = dq.dq_report(df)
            with conn, conn.cursor() as cur:
                execute_values(cur, """INSERT INTO dq_daily (day, jenis, tertangkap, total_pesan) VALUES %s
                    ON CONFLICT (day, jenis) DO UPDATE SET tertangkap = EXCLUDED.tertangkap, total_pesan = EXCLUDED.total_pesan""",
                               [(day.date(), r.jenis, int(r.tertangkap), len(df)) for r in rep.itertuples()])
            hourly = health.health_index(features.hourly(dq.clean(df)))
            hourly = hourly[(hourly["ts_hour"] >= start) & (hourly["ts_hour"] < t1)]
            if len(hourly):
                with conn, conn.cursor() as cur:
                    mk = _load_dims(cur, hourly["machine_id"].unique(), [_utc(h) for h in sorted(hourly["ts_hour"].unique())])
                    hourly["machine_key"] = hourly["machine_id"].map(mk)
                    hourly["time_key"] = hourly["ts_hour"].map(lambda t: time_key(_utc(t)))
                    cols = ["machine_key", "time_key", "vib_avg", "vib_max", "temp_avg", "load_avg", "parts_count",
                            "run_minutes", "idle_minutes", "down_minutes", "health_index"]
                    execute_values(cur, """INSERT INTO fact_machine_hourly (machine_key, time_key, vib_avg, vib_max, temp_avg, load_avg,
                        parts_count, run_minutes, idle_minutes, down_minutes, health_index) VALUES %s
                        ON CONFLICT (machine_key, time_key) DO UPDATE SET vib_avg = EXCLUDED.vib_avg, vib_max = EXCLUDED.vib_max,
                        temp_avg = EXCLUDED.temp_avg, load_avg = EXCLUDED.load_avg, parts_count = EXCLUDED.parts_count,
                        run_minutes = EXCLUDED.run_minutes, idle_minutes = EXCLUDED.idle_minutes, down_minutes = EXCLUDED.down_minutes,
                        health_index = EXCLUDED.health_index""", _rows(hourly, cols))
                n_total += len(hourly)
        print("hari %s: %d pesan" % (day.date(), len(docs)), flush=True)
        day += timedelta(days=1)
    conn.close()
    print("etl_load selesai: %d baris fakta per jam dari %s" % (n_total, _iso(start)), flush=True)
    return _iso(start)


def dq_gate():
    """Gerbang kualitas data: gagal bila persentase data kotor harian jauh di atas wajar (mis. sensor atau simulator rusak)."""
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""SELECT day, jenis, tertangkap, total_pesan FROM dq_daily
                       WHERE day = (SELECT MAX(day) FROM dq_daily) ORDER BY jenis""")
        rows = cur.fetchall()
    bad = [(d, j, t, n) for d, j, t, n in rows if n and 100.0 * t / n > MAX_DIRTY_PCT]
    for d, j, t, n in rows:
        print("DQ %s %-13s %6d dari %d (%.2f%%)" % (d, j, t, n, 100.0 * t / max(n, 1)), flush=True)
    if bad:
        raise ValueError("Data kotor melewati %.0f%%: %s" % (MAX_DIRTY_PCT, bad))
    return len(rows)


def predict_rul(start_iso):
    """Hitung RUL untuk jam yang baru dimuat (jendela 48 jam, termasuk riwayat sebelumnya) dan simpan ke fact_machine_hourly."""
    if not start_iso:
        return 0
    start = datetime.strptime(start_iso, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""SELECT m.machine_id, f.machine_key, f.time_key, t.ts_hour, f.vib_avg::float, f.idle_minutes::float, f.down_minutes::float
                       FROM fact_machine_hourly f JOIN dim_time t USING (time_key) JOIN dim_machine m USING (machine_key)
                       WHERE t.ts_hour >= %s ORDER BY t.ts_hour""", (start - timedelta(hours=health.WINDOW_H),))
        data = cur.fetchall()
        if not data:
            return 0
        df = pd.DataFrame(data, columns=["machine_id", "machine_key", "time_key", "ts_hour", "vib_avg", "idle_minutes", "down_minutes"])
        df["ts_hour"] = pd.to_datetime(df["ts_hour"], utc=True)
        out = health.rul_series(df)
        out = out[out["ts_hour"] >= pd.Timestamp(start)]
        execute_values(cur, """UPDATE fact_machine_hourly f SET rul_hours = v.rul
                               FROM (VALUES %s) AS v(mk, tk, rul) WHERE f.machine_key = v.mk AND f.time_key = v.tk""",
                       _rows(out, ["machine_key", "time_key", "rul_hours"]), template="(%s, %s, %s::numeric)")
    print("predict_rul: %d jam diperbarui" % len(out), flush=True)
    return len(out)


ALERT_SQL = """
INSERT INTO fact_alert (machine_key, time_key, failure_type_key, severity, alert_ts, trigger_value, message)
SELECT x.machine_key, x.time_key, ft.failure_type_key, %(sev)s, x.ts_hour, x.val, %(msg)s
FROM (SELECT f.machine_key, f.time_key, t.ts_hour, {val} AS val,
             LAG({val}) OVER (PARTITION BY f.machine_key ORDER BY t.ts_hour) AS prev
      FROM fact_machine_hourly f JOIN dim_time t USING (time_key)) x
JOIN dim_failure_type ft ON ft.name = %(name)s
WHERE {cond_now} AND (x.prev IS NULL OR NOT ({cond_prev}))
ON CONFLICT (machine_key, time_key, failure_type_key) DO NOTHING"""


def build_alerts():
    """Catat alert pada jam saat kondisi mulai berlaku (onset), bukan tiap jam: RUL < 48 jam, mesin DOWN, getaran >= 7.1 mm/s."""
    specs = [
        dict(name="maintenance_due", sev="warning", val="f.rul_hours", msg="RUL dari tren getaran di bawah 48 jam",
             cond_now="x.val IS NOT NULL AND x.val < 48", cond_prev="x.prev IS NOT NULL AND x.prev < 48"),
        dict(name="machine_down", sev="critical", val="f.down_minutes", msg="Mesin DOWN (30 menit atau lebih dalam satu jam)",
             cond_now="x.val >= 30", cond_prev="x.prev >= 30"),
        dict(name="vibration_critical", sev="critical", val="f.vib_avg", msg="Rata-rata getaran per jam melewati 7.1 mm/s",
             cond_now="x.val >= 7.1", cond_prev="x.prev >= 7.1"),
    ]
    n = 0
    with connect() as conn, conn.cursor() as cur:
        for s in specs:
            cur.execute(ALERT_SQL.format(val=s["val"], cond_now=s["cond_now"], cond_prev=s["cond_prev"]),
                        dict(sev=s["sev"], msg=s["msg"], name=s["name"]))
            n += cur.rowcount
        cur.execute("SELECT COUNT(*) FROM fact_alert")
        print("build_alerts: %d baru, total %d" % (n, cur.fetchone()[0]), flush=True)
    return n


if __name__ == "__main__":
    s = etl_load()
    dq_gate()
    predict_rul(s)
    build_alerts()
