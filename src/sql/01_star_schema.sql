-- Star schema data warehouse PID-D-001 (PostgreSQL, database dwh).
-- Dijalankan otomatis saat volume Postgres pertama kali dibuat. Aman diulang (IF NOT EXISTS).
--
-- Dua tabel fakta berbagi dimensi mesin dan waktu:
--   fact_machine_hourly : grain 1 mesin x 1 jam (kondisi, produksi, status, HI, RUL)
--   fact_alert          : grain 1 alert (mesin, jam, jenis kegagalan)
-- Tabel rt_agg, rt_alert (milik Spark) dan dq_daily (hasil data quality) dibuat di skrip lain; jangan dibuat di sini.

-- ---------- dimensi ----------
CREATE TABLE IF NOT EXISTS dim_machine (
    machine_key           SERIAL PRIMARY KEY,
    machine_id            VARCHAR(16) NOT NULL UNIQUE,          -- kunci alami, mis. CNC-01 (dipakai pemuat ETL)
    machine_type          VARCHAR(40) NOT NULL DEFAULT 'CNC',
    install_date          DATE,
    service_interval_days INTEGER,
    last_service_date     DATE
);

CREATE TABLE IF NOT EXISTS dim_sensor (
    sensor_key  SERIAL PRIMARY KEY,
    device_id   VARCHAR(24) NOT NULL,                           -- mis. CNC-01-VIB, PRD-01
    device_type VARCHAR(24) NOT NULL,                           -- vibration | spindle | production
    machine_key INTEGER NOT NULL REFERENCES dim_machine(machine_key),
    unit        VARCHAR(16),
    valid_min   NUMERIC,                                        -- rentang valid (data di luar ini = out_of_range)
    valid_max   NUMERIC,
    UNIQUE (device_id, machine_key)                             -- PRD-k mencakup dua mesin, jadi satu baris per mesin
);

-- time_key = YYYYMMDDHH (mis. 2026120314), ditentukan dari ts_hour sehingga pemuat tidak perlu mencari kunci.
CREATE TABLE IF NOT EXISTS dim_time (
    time_key    INTEGER PRIMARY KEY,
    ts_hour     TIMESTAMPTZ NOT NULL UNIQUE,                    -- awal jam, UTC
    date        DATE NOT NULL,
    hour        SMALLINT NOT NULL CHECK (hour BETWEEN 0 AND 23),
    day_of_week SMALLINT NOT NULL CHECK (day_of_week BETWEEN 0 AND 6),  -- 0 = Senin
    day_type    VARCHAR(8) NOT NULL CHECK (day_type IN ('weekday', 'weekend'))
);

CREATE TABLE IF NOT EXISTS dim_failure_type (
    failure_type_key SERIAL PRIMARY KEY,
    name             VARCHAR(40) NOT NULL UNIQUE,
    description      TEXT
);

INSERT INTO dim_failure_type (name, description) VALUES
    ('vibration_critical', 'Getaran rata-rata 1 menit melewati 7.1 mm/s (alert real-time)'),
    ('temp_critical',      'Suhu spindle rata-rata 1 menit melewati 90 C (alert real-time)'),
    ('maintenance_due',    'RUL dari tren getaran di bawah 48 jam (prediktif)'),
    ('machine_down',       'Mesin berstatus DOWN selama satu jam penuh')
ON CONFLICT (name) DO NOTHING;

-- ---------- fakta ----------
-- Grain: satu baris per mesin per jam. UNIQUE (machine_key, time_key) membuat muatan ulang idempoten (upsert).
CREATE TABLE IF NOT EXISTS fact_machine_hourly (
    machine_key  INTEGER NOT NULL REFERENCES dim_machine(machine_key),
    time_key     INTEGER NOT NULL REFERENCES dim_time(time_key),
    vib_avg      NUMERIC(8, 3),      -- mm/s RMS
    vib_max      NUMERIC(8, 3),
    temp_avg     NUMERIC(8, 2),      -- C
    load_avg     NUMERIC(8, 2),      -- persen
    parts_count  INTEGER DEFAULT 0,  -- produksi dalam jam itu
    run_minutes  NUMERIC(6, 2) DEFAULT 0,
    idle_minutes NUMERIC(6, 2) DEFAULT 0,
    down_minutes NUMERIC(6, 2) DEFAULT 0,
    health_index NUMERIC(6, 2),      -- 0..100
    rul_hours    NUMERIC(8, 1),      -- NULL = stabil / data kurang
    PRIMARY KEY (machine_key, time_key)
);
CREATE INDEX IF NOT EXISTS ix_fmh_time ON fact_machine_hourly (time_key);

-- Grain: satu baris per alert. UNIQUE membuat alert yang sama tidak tercatat dua kali saat ETL diulang.
CREATE TABLE IF NOT EXISTS fact_alert (
    alert_key        BIGSERIAL PRIMARY KEY,
    machine_key      INTEGER NOT NULL REFERENCES dim_machine(machine_key),
    time_key         INTEGER NOT NULL REFERENCES dim_time(time_key),
    failure_type_key INTEGER NOT NULL REFERENCES dim_failure_type(failure_type_key),
    severity         VARCHAR(12) NOT NULL,
    alert_ts         TIMESTAMPTZ NOT NULL,
    trigger_value    NUMERIC(10, 3),
    message          TEXT,
    UNIQUE (machine_key, time_key, failure_type_key)
);
CREATE INDEX IF NOT EXISTS ix_alert_time ON fact_alert (time_key);
