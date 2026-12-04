# Instruksi Azzam: Skema Database, Konfigurasi Skenario, dan Laporan

Baca dulu `docs/MULAI_DI_SINI.md` (persiapan Git dan data contoh).

Folder milikmu: `src/sql/`, `laporan.md`, `slides.pdf`, dan mempelajari `config/scenario.yaml` (dashboard Grafana dikerjakan Rizky).
Semua dikerjakan di laptop sendiri, tanpa Mac mini. Docker Desktop dipakai hanya untuk menguji SQL.

## Tujuan
Menyiapkan skema database (MySQL untuk master data, PostgreSQL untuk data warehouse), menyetel skenario simulator, dan menulis laporan
sedikit demi sedikit. Dashboard Grafana dikerjakan Rizky.

> **Status: draf kode sudah tersedia dari Rizky (di paket zip). Baca `BACA_DULU_AZZAM.md` di paket lebih dulu; dokumen ini adalah spesifikasi di balik draf itu.**

## Urutan pengerjaan
Kerjakan berurutan. Tugas 1 paling mendesak karena Zahra dan Rizky menunggu skema ini.

### Tugas 1: DDL star schema PostgreSQL (`src/sql/01_star_schema.sql`)
Tulis `CREATE TABLE` untuk tabel berikut. Tipe data tentukan sendiri yang wajar (jelaskan pilihanmu di komentar).

| Tabel | Jenis | Isi |
|---|---|---|
| `dim_machine` | dimensi | `machine_key` (PK), `machine_id` (mis. CNC-01), `machine_type`, `install_date`, `service_interval_days`, `last_service_date` |
| `dim_sensor` | dimensi | `sensor_key` (PK), `device_id`, `device_type`, `machine_key` (FK), `unit`, nilai ambang atau rentang valid |
| `dim_time` | dimensi | `time_key` (PK), `ts_hour` (jam penuh), `date`, `hour`, `day_of_week`, `day_type` (weekday atau weekend) |
| `dim_failure_type` | dimensi (opsional) | `failure_type_key` (PK), `name`, `description` (mis. vibration_critical, maintenance_due) |
| `fact_machine_hourly` | fakta | grain: 1 mesin x 1 jam. FK `machine_key`, `time_key`. Ukuran: `vib_avg`, `vib_max`, `temp_avg`, `load_avg`, `parts_count`, `run_minutes`, `idle_minutes`, `down_minutes`, `health_index`, `rul_hours` (boleh NULL) |
| `fact_alert` | fakta | 1 baris per alert. FK `machine_key`, `time_key`, `failure_type_key`. Ukuran: `severity`, `alert_ts`, `trigger_value`, `message` |

Aturan: beri PRIMARY KEY dan FOREIGN KEY, dan buat `UNIQUE (machine_key, time_key)` pada `fact_machine_hourly` supaya muatan ulang tidak menggandakan data.

Uji di laptop kamu:
```bash
docker run --rm -d --name pg-test -e POSTGRES_PASSWORD=test -p 5433:5432 postgres:16
# tunggu beberapa detik, lalu:
docker exec -i pg-test psql -U postgres < src/sql/01_star_schema.sql
docker exec -it pg-test psql -U postgres -c "\dt"
# selesai: docker rm -f pg-test
```
Di PowerShell tanda `<` tidak berlaku; pakai `Get-Content src\sql\01_star_schema.sql -Raw | docker exec -i pg-test psql -U postgres`. Perintah lengkap yang sudah diuji ada di `BACA_DULU_AZZAM.md`.
Selesai bila semua tabel terbentuk tanpa error. Commit, push, lalu kabari Zahra dan Rizky.

### Tugas 2: Master data MySQL (`src/sql/02_master_mysql.sql`)
Buat tabel dan isi data untuk:
- `machines`: 10 mesin (CNC-01 sampai CNC-10) dengan tipe, tanggal pasang, dan interval servis (data karangan yang wajar).
- `devices`: 25 perangkat (`CNC-01-VIB` sampai `CNC-10-VIB`, `CNC-01-SPN` sampai `CNC-10-SPN`, `PRD-01` sampai `PRD-05`), dan `PRD-k` mencakup mesin `2k-1` dan `2k`.
- `thresholds`: ambang per jenis sensor: getaran valid 0 sampai 25 mm/s, kritis 7.1 mm/s; suhu valid 0 sampai 150, referensi sehat 60, kritis 90;
  beban valid 0 sampai 100, referensi 70, kritis 100; rpm valid 0 sampai 12000.
- `service_schedule`: jadwal servis tiap mesin.
Uji dengan `docker run --rm -d --name my-test -e MYSQL_ROOT_PASSWORD=test -p 3307:3306 mysql:8.0`, lalu `docker exec -i my-test mysql -uroot -ptest < src/sql/02_master_mysql.sql` (buat database di dalam berkasnya).

### Tugas 3: Tiga pertanyaan warehouse (`src/sql/03_queries.sql`)
Tulis query PostgreSQL untuk:
1. Mesin dengan downtime terbanyak (jumlah `down_minutes`) dan mesin dengan alert terbanyak.
2. Tren health index rata-rata per hari untuk tiap mesin.
3. Availability per mesin per hari (`run_minutes` dibagi total menit, dalam persen).
Query ini belum bisa diuji dengan data sungguhan, jadi cukup pastikan sintaksnya benar lewat tabel kosong atau beberapa baris buatan tangan. Kamu akan memakainya lagi untuk panel Grafana.

### Tugas 4: Skenario simulator (`config/scenario.yaml`)
Berkasnya sudah ada dengan nilai bawaan. Pahami tiap bagian (ada komentar di dalamnya). Boleh menyetel, misalnya persentase data kotor atau `fail_at_hour`.
Syaratnya: CNC-01 (mesin A) rusak di hari ke-6, CNC-02 (mesin B) masih RUN dengan RUL di bawah 48 jam, dan CNC-03 (mesin C) sehat dengan banyak spike.
Kalau mengubah, beri tahu Rizky supaya data contoh dibuat ulang. Kamu harus bisa menjelaskan arti tiap parameter saat tanya jawab.

### Tugas 5: Laporan dicicil (`laporan.md`)
`laporan.md` sudah ada kerangkanya di akar repo (bagian 1, 2, 8, dan 9 sudah diisi Rizky dari sisi infrastruktur). Isi bertahap, jangan menunggu minggu terakhir. Bagianmu:
- **Bagian 3** (star schema): diagram tabel, grain, kunci, dan alasan pilihan (dari Tugas 1), plus tiga query dari Tugas 3.
- **Bagian 6** (tiga temuan berbasis data): setelah warehouse terisi dan dashboard jalan.
- **Bagian 9** (penggunaan AI): isi baris Azzam. Bagian 4 dan 5 diisi Zahra, bagian 7 diisi Rizky.

### Tugas 6: Slide
- Slide (`slides.pdf`): dikerjakan setelah semua komponen dibekukan. Grafana dan video diambil alih Rizky (lihat pembaruan 4 Des di bawah).

## Hasil yang harus ada saat selesai (tahap sekarang)
1. `src/sql/01_star_schema.sql`, `02_master_mysql.sql`, `03_queries.sql` ter-commit atas akunmu, dan sudah dicoba di Docker lokal.
2. `laporan.md` bagian 3 terisi (bagian 6 menyusul setelah warehouse terisi).
3. Kamu bisa menjelaskan tiap tabel dan kolom, dan kenapa grain `fact_machine_hourly` adalah mesin per jam.


---
# Pembaruan 4 Des: Grafana, slide kerangka, dan video diambil alih Rizky

Untuk mengejar tenggat 6 Des, **semua panel Grafana (real-time dan historis) dikerjakan Rizky**, dan **video demo direkam Zahra** (lihat `docs/PANDUAN_VIDEO_ZAHRA.md`). Kamu tidak perlu membuat dashboard. Penyuntingan video dan slide tetap bisa kamu bantu.
Jatahmu: **`01_star_schema.sql` (paling mendesak, malam ini), `02_master_mysql.sql`, `03_queries.sql`, `laporan.md`, dan slide.**

## Aturan agar DDL-mu langsung terpasang di sistem
- Berkas `src/sql/01_star_schema.sql` otomatis dijalankan ke database PostgreSQL `dwh` saat sistem pertama kali dinyalakan. Tulis `CREATE TABLE IF NOT EXISTS`.
- Nama tabel dan kolom harus tepat seperti tabel di Tugas 1 di atas, karena Rizky menulis pemuatnya sekarang. Sebelum menyimpang, kabari Rizky.
- Jangan memakai awalan `rt_` (milik Spark: `rt_agg`, `rt_alert`) dan jangan membuat tabel `dq_daily` (dibuat Rizky).
- Berkas `src/sql/02_master_mysql.sql` otomatis dijalankan ke MySQL (pengguna `root`). Berkasnya harus membuat database sendiri (`CREATE DATABASE IF NOT EXISTS master; USE master;`).
- Uji sebelum commit: `docker compose up -d postgres mysql`, lalu `docker compose exec postgres psql -U pid -d dwh -c "\dt"`.
  Kalau DDL berubah, terapkan ulang dengan `docker compose down -v` lalu `docker compose up -d postgres mysql`.
- Port bentrok dengan MySQL/Postgres di laptopmu? Isi `POSTGRES_PORT=15432` dan `MYSQL_PORT=13306` di `.env`.

Slide: kerangka diberikan Rizky setelah sistem beku; kamu mengisi penjelasan skema dan data warehouse.

Draf lengkap `01_star_schema.sql`, `02_master_mysql.sql`, dan `03_queries.sql` sudah disiapkan Rizky dengan bantuan Claude Code di paket zip yang dikirim Rizky.
Cara memakainya ada di `BACA_DULU_AZZAM.md` di dalam paket itu. Kamu wajib membaca, menguji,
memahami keputusan desainnya, lalu commit dari akunmu sendiri dan menyebutkannya jujur di bagian penggunaan AI. Tugas 4 (skenario) sudah beres: cukup dipelajari.
