-- Master data (MySQL). Dijalankan otomatis oleh container mysql saat volume pertama kali dibuat.
CREATE DATABASE IF NOT EXISTS master CHARACTER SET utf8mb4;
USE master;

CREATE TABLE IF NOT EXISTS machines (
    machine_id            VARCHAR(16) PRIMARY KEY,
    machine_type          VARCHAR(40) NOT NULL,
    install_date          DATE NOT NULL,
    service_interval_days INT NOT NULL,
    last_service_date     DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS devices (
    device_id   VARCHAR(24) PRIMARY KEY,
    device_type VARCHAR(24) NOT NULL,        -- vibration | spindle | production
    unit        VARCHAR(16)
);

-- PRD-k (penghitung produksi) mencakup dua mesin (2k-1 dan 2k), jadi pemetaan dibuat sebagai tabel terpisah.
CREATE TABLE IF NOT EXISTS device_machine (
    device_id  VARCHAR(24) NOT NULL,
    machine_id VARCHAR(16) NOT NULL,
    PRIMARY KEY (device_id, machine_id),
    FOREIGN KEY (device_id) REFERENCES devices(device_id),
    FOREIGN KEY (machine_id) REFERENCES machines(machine_id)
);

CREATE TABLE IF NOT EXISTS thresholds (
    sensor_type VARCHAR(24) PRIMARY KEY,     -- vibration | temperature | load | rpm
    unit        VARCHAR(16) NOT NULL,
    valid_min   DECIMAL(10, 2) NOT NULL,
    valid_max   DECIMAL(10, 2) NOT NULL,
    healthy_ref DECIMAL(10, 2),
    critical    DECIMAL(10, 2)
);

CREATE TABLE IF NOT EXISTS service_schedule (
    id           INT AUTO_INCREMENT PRIMARY KEY,
    machine_id   VARCHAR(16) NOT NULL,
    planned_date DATE NOT NULL,
    service_type VARCHAR(24) NOT NULL,       -- rutin | inspeksi | penggantian
    UNIQUE (machine_id, planned_date, service_type),
    FOREIGN KEY (machine_id) REFERENCES machines(machine_id)
);

INSERT INTO machines VALUES
    ('CNC-01', 'CNC Milling 3-axis',  '2021-03-15', 90,  '2026-09-20'),
    ('CNC-02', 'CNC Milling 3-axis',  '2021-03-15', 90,  '2026-09-25'),
    ('CNC-03', 'CNC Lathe',           '2022-01-10', 120, '2026-08-30'),
    ('CNC-04', 'CNC Lathe',           '2022-01-10', 120, '2026-09-05'),
    ('CNC-05', 'CNC Milling 5-axis',  '2022-07-01', 60,  '2026-10-15'),
    ('CNC-06', 'CNC Milling 5-axis',  '2022-07-01', 60,  '2026-10-20'),
    ('CNC-07', 'CNC Router',          '2023-02-20', 120, '2026-09-10'),
    ('CNC-08', 'CNC Router',          '2023-02-20', 120, '2026-09-12'),
    ('CNC-09', 'CNC Milling 3-axis',  '2024-05-05', 90,  '2026-10-01'),
    ('CNC-10', 'CNC Milling 3-axis',  '2024-05-05', 90,  '2026-10-03')
ON DUPLICATE KEY UPDATE machine_type = VALUES(machine_type);

-- 25 perangkat: 10 VIB + 10 SPN + 5 PRD
INSERT INTO devices (device_id, device_type, unit) VALUES
    ('CNC-01-VIB','vibration','mm/s'),('CNC-02-VIB','vibration','mm/s'),('CNC-03-VIB','vibration','mm/s'),('CNC-04-VIB','vibration','mm/s'),
    ('CNC-05-VIB','vibration','mm/s'),('CNC-06-VIB','vibration','mm/s'),('CNC-07-VIB','vibration','mm/s'),('CNC-08-VIB','vibration','mm/s'),
    ('CNC-09-VIB','vibration','mm/s'),('CNC-10-VIB','vibration','mm/s'),
    ('CNC-01-SPN','spindle','C'),('CNC-02-SPN','spindle','C'),('CNC-03-SPN','spindle','C'),('CNC-04-SPN','spindle','C'),
    ('CNC-05-SPN','spindle','C'),('CNC-06-SPN','spindle','C'),('CNC-07-SPN','spindle','C'),('CNC-08-SPN','spindle','C'),
    ('CNC-09-SPN','spindle','C'),('CNC-10-SPN','spindle','C'),
    ('PRD-01','production','pcs'),('PRD-02','production','pcs'),('PRD-03','production','pcs'),('PRD-04','production','pcs'),('PRD-05','production','pcs')
ON DUPLICATE KEY UPDATE device_type = VALUES(device_type);

INSERT IGNORE INTO device_machine (device_id, machine_id) VALUES
    ('CNC-01-VIB','CNC-01'),('CNC-02-VIB','CNC-02'),('CNC-03-VIB','CNC-03'),('CNC-04-VIB','CNC-04'),('CNC-05-VIB','CNC-05'),
    ('CNC-06-VIB','CNC-06'),('CNC-07-VIB','CNC-07'),('CNC-08-VIB','CNC-08'),('CNC-09-VIB','CNC-09'),('CNC-10-VIB','CNC-10'),
    ('CNC-01-SPN','CNC-01'),('CNC-02-SPN','CNC-02'),('CNC-03-SPN','CNC-03'),('CNC-04-SPN','CNC-04'),('CNC-05-SPN','CNC-05'),
    ('CNC-06-SPN','CNC-06'),('CNC-07-SPN','CNC-07'),('CNC-08-SPN','CNC-08'),('CNC-09-SPN','CNC-09'),('CNC-10-SPN','CNC-10'),
    ('PRD-01','CNC-01'),('PRD-01','CNC-02'),('PRD-02','CNC-03'),('PRD-02','CNC-04'),('PRD-03','CNC-05'),
    ('PRD-03','CNC-06'),('PRD-04','CNC-07'),('PRD-04','CNC-08'),('PRD-05','CNC-09'),('PRD-05','CNC-10');

INSERT INTO thresholds (sensor_type, unit, valid_min, valid_max, healthy_ref, critical) VALUES
    ('vibration',   'mm/s', 0, 25,    2.0,  7.1),
    ('temperature', 'C',    0, 150,   60.0, 90.0),
    ('load',        'persen', 0, 100, 70.0, 100.0),
    ('rpm',         'rpm',  0, 12000, NULL, NULL)
ON DUPLICATE KEY UPDATE valid_max = VALUES(valid_max);

-- jadwal servis berikutnya = last_service_date + service_interval_days (dua jadwal ke depan per mesin)
INSERT IGNORE INTO service_schedule (machine_id, planned_date, service_type)
SELECT machine_id, DATE_ADD(last_service_date, INTERVAL service_interval_days DAY), 'rutin' FROM machines
UNION ALL
SELECT machine_id, DATE_ADD(last_service_date, INTERVAL service_interval_days * 2 DAY), 'inspeksi' FROM machines;
