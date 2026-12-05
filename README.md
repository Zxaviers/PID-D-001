# PID-D-001: Pipeline Data Predictive Maintenance CNC (Topik 2, Varian A)

Proyek Akhir Pengolahan dan Integrasi Data. Simulator Python, MQTT, bridge, Kafka, Spark Structured Streaming,
MongoDB (raw), MySQL (master), Airflow (ETL Pandas dan data quality), data warehouse PostgreSQL (star schema),
dan dashboard Grafana. Seluruhnya berjalan lokal dengan Docker Compose, satu perintah.

Kelompok: Azzam Galen Crosdiyanto, Zahra Azalea Siregar, Rizky Mardhani.

> Status: seluruh pipeline (simulator, MQTT, Kafka, Spark, Mongo, ETL Airflow, star schema PostgreSQL, Grafana) sudah diuji dari awal
> di Docker Windows dan Mac mini (Apple Silicon). Laporan, slide, dan video demo sudah selesai.

Video demo (maksimal 5 menit): https://drive.google.com/file/d/1NqJz36CNNOMc7q7tLnbQqoQ4DESeeRn-/view

## Arsitektur
```
Simulator --MQTT--> Mosquitto --bridge--> Kafka (cnc.raw) --+--> consumer --> MongoDB (data mentah)
   |                                                        +--> Spark Structured Streaming --> PostgreSQL rt_agg, rt_alert
   +-- backfill 7 hari langsung ke MongoDB
MySQL (master data) + MongoDB --Airflow (Pandas ETL, data quality, health index, RUL)--> PostgreSQL (star schema) --> Grafana
```

## Prasyarat
- Docker dengan Docker Compose, RAM untuk Docker minimal 8 GB, akses internet saat pertama kali membangun image. Tidak perlu Python di komputer host.

## Menjalankan seluruh sistem
```bash
cp .env.example .env      # opsional; semua variabel punya nilai bawaan
docker compose up -d --build
docker compose ps
```
Pertama kali butuh beberapa menit (membangun image, mengunduh konektor Spark, backfill 7 hari). Urutan start diatur `depends_on`.
Simulator live berjalan otomatis setelah backfill selesai dan melanjutkan tren degradasi yang sama.

| Layanan | Alamat | Akun |
|---|---|---|
| Grafana | http://localhost:3000 | admin / admin |
| Airflow | http://localhost:8080 | admin / admin |
| PostgreSQL (warehouse `dwh`) | localhost:5432 | pid / pid_local |
| MySQL (master data) | localhost:3306 | root / mysql_local |
| MongoDB (`pid.raw`) | localhost:27017 | tanpa akun |
| Kafka | localhost:9092 | |
| MQTT | localhost:1883 | |

Kredensial di atas hanya nilai bawaan untuk lingkungan lokal; ubah lewat `.env`.

Mematikan: `docker compose down`. Mengulang dari nol (menghapus semua data): `docker compose down -v`.

## Pemeriksaan cepat
```bash
docker compose exec mongo mongosh --quiet --eval 'db.getSiblingDB("pid").raw.countDocuments()'
docker compose exec postgres psql -U pid -d dwh -c 'SELECT machine_id, window_start, vib_avg FROM rt_agg ORDER BY window_start DESC LIMIT 5'
docker compose logs --tail 20 bridge consumer spark
```

## Simulator
Bangun image sekali (bila tidak lewat compose):
```bash
docker build -f src/simulator/Dockerfile -t pid-sim .
```

Mode berkas (tanpa MQTT atau Kafka). Cocok untuk mengerjakan ETL, data quality, SQL, dan dashboard:
```bash
docker run --rm -v "$PWD/data:/app/data" pid-sim backfill --sink file --out data/out
```
Keluaran: `data/out/messages.jsonl` (pesan sesuai urutan kirim), `data/out/truth_log.jsonl` (log kebenaran data kotor), dan
`data/out/meta.json` (ringkasan, termasuk jumlah data kotor yang disisipkan per jenis).

Data contoh kecil sudah ada di `data/sample/`:
- `week_900s.jsonl`: 7 hari penuh dengan 1 pesan per 15 menit per perangkat, menampilkan tren degradasi CNC-01 dan CNC-02.
- `last3h_30s.jsonl`: 3 jam terakhir dengan resolusi 30 detik.
- `*_truth_log.jsonl` dan `*_meta.json`: log kebenaran dan ringkasan pasangannya.

Skenario (3 mesin bertema, sisanya normal) ada di `config/scenario.yaml`. Peluang data kotor bisa ditimpa lewat `.env`.

## Skema pesan
```json
{"device_id":"CNC-07-VIB","device_type":"vibration","machine_id":"CNC-07",
 "timestamp":"2026-11-20T09:15:02Z","seq":10452,
 "data":{"vibration_rms_mms":3.8,"peak_g":1.2}}
```
`seq` naik per perangkat. Untuk penghitung produksi (`PRD-xx`), satu perangkat mengirim dua pesan per tick (satu per mesin),
sehingga `seq` tetap unik per `device_id`. Topik MQTT: `factory/cnc/{machine_id}/{device_type}`.

## Struktur repo
```
docker-compose.yml   .env.example   config/   data/sample/
src/simulator  src/bridge  src/consumer  src/spark     (Rizky)
src/etl (dq, features, health, tes)                     (Zahra)
src/etl/pipeline.py  src/dags  src/dashboard           (Rizky)
src/sql                                                (Azzam)
docs/  refleksi/  laporan.md  slides.pdf   (video demo: tautan Drive di bagian atas)
```

## Pembagian peran
Lihat `docs/PEMBAGIAN_TUGAS.md`. Instruksi per anggota ada di `docs/`.

## Penggunaan AI
Dicatat di `laporan.md` (bagian pernyataan penggunaan AI). Kerangka simulator, bridge, consumer, Spark job, dan compose disusun dengan bantuan Claude Code
dan diadaptasi dari modul praktikum PID (Kafka KRaft, bridge MQTT ke Kafka).
