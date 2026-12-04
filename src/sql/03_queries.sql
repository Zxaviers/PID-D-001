-- Tiga pertanyaan analitik pada star schema (PostgreSQL). Dipakai juga sebagai sumber panel Grafana historis.

-- Q1a. Mesin dengan downtime terbanyak (total menit DOWN).
SELECT m.machine_id,
       ROUND(SUM(f.down_minutes), 0) AS total_down_minutes,
       ROUND(SUM(f.down_minutes) / 60.0, 1) AS total_down_hours
FROM fact_machine_hourly f
JOIN dim_machine m ON m.machine_key = f.machine_key
GROUP BY m.machine_id
ORDER BY total_down_minutes DESC
LIMIT 5;

-- Q1b. Mesin dengan alert terbanyak, dipecah menurut jenis kegagalan.
SELECT m.machine_id,
       t.name AS failure_type,
       COUNT(*) AS jumlah_alert
FROM fact_alert a
JOIN dim_machine m ON m.machine_key = a.machine_key
JOIN dim_failure_type t ON t.failure_type_key = a.failure_type_key
GROUP BY m.machine_id, t.name
ORDER BY jumlah_alert DESC, m.machine_id;

-- Q2. Tren health index rata-rata per hari untuk tiap mesin.
SELECT d.date,
       m.machine_id,
       ROUND(AVG(f.health_index), 1) AS avg_health_index,
       ROUND(MIN(f.health_index), 1) AS min_health_index
FROM fact_machine_hourly f
JOIN dim_machine m ON m.machine_key = f.machine_key
JOIN dim_time d    ON d.time_key = f.time_key
GROUP BY d.date, m.machine_id
ORDER BY d.date, m.machine_id;

-- Q3. Availability per mesin per hari (menit RUN dibagi total menit teramati, persen).
SELECT d.date,
       m.machine_id,
       ROUND(100.0 * SUM(f.run_minutes)
             / NULLIF(SUM(f.run_minutes + f.idle_minutes + f.down_minutes), 0), 1) AS availability_pct
FROM fact_machine_hourly f
JOIN dim_machine m ON m.machine_key = f.machine_key
JOIN dim_time d    ON d.time_key = f.time_key
GROUP BY d.date, m.machine_id
ORDER BY d.date, m.machine_id;
