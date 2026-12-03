-- Tabel real-time yang ditulis Spark Structured Streaming (database dwh).
-- Terpisah dari star schema warehouse (src/sql/01_star_schema.sql, milik Azzam).

CREATE TABLE IF NOT EXISTS rt_agg (
    window_minutes  INTEGER          NOT NULL,   -- 1 atau 10
    window_start    TIMESTAMPTZ      NOT NULL,
    machine_id      TEXT             NOT NULL,
    vib_avg         DOUBLE PRECISION,
    vib_max         DOUBLE PRECISION,
    temp_avg        DOUBLE PRECISION,
    temp_max        DOUBLE PRECISION,
    load_avg        DOUBLE PRECISION,
    load_max        DOUBLE PRECISION,
    n_msgs          INTEGER,
    PRIMARY KEY (window_minutes, window_start, machine_id)
);

CREATE TABLE IF NOT EXISTS rt_alert (
    machine_id      TEXT             NOT NULL,
    alert_type      TEXT             NOT NULL,   -- vibration_critical, temp_critical
    window_start    TIMESTAMPTZ      NOT NULL,
    severity        TEXT             NOT NULL,
    trigger_value   DOUBLE PRECISION,
    threshold       DOUBLE PRECISION,
    message         TEXT,
    PRIMARY KEY (machine_id, alert_type, window_start)
);

CREATE INDEX IF NOT EXISTS rt_agg_time_idx ON rt_agg (window_start);
CREATE INDEX IF NOT EXISTS rt_alert_time_idx ON rt_alert (window_start);
