# PID-D-001: Pipeline Data Predictive Maintenance CNC (Topik 2, Varian A)

Proyek Akhir Pengolahan dan Integrasi Data. Simulator Python, MQTT, bridge, Kafka, Spark Structured Streaming,
MongoDB (raw), MySQL (master), Airflow (ETL Pandas dan data quality), data warehouse PostgreSQL (star schema),
dan dashboard Grafana. Seluruhnya berjalan lokal dengan Docker Compose.

Kelompok: Azzam Galen Crosdiyanto, Zahra Azalea Siregar, Rizky Mardhani.

> Status: kerangka W3. Compose dasar (Mosquitto, Kafka, MongoDB) dan simulator (mode berkas, MQTT, MongoDB) sudah ada.
> Spark, Airflow, PostgreSQL, dan Grafana menyusul. Dokumen ini diperbarui seiring pengerjaan.

## Prasyarat
- Docker dengan Docker Compose. Tidak perlu Python di komputer host.

## Menjalankan layanan dasar
```bash
cp .env.example .env
docker compose up -d
docker compose ps
```
Topik Kafka `cnc.raw` dibuat otomatis oleh layanan `kafka-init`. Layanan `bridge` meneruskan pesan MQTT `factory/cnc/#` ke topik itu
tanpa mengubah isinya (data mentah). Image `bridge` dibangun saat `docker compose up` pertama kali dan butuh akses internet untuk `pip`.

Simulator live (1 pesan per detik per perangkat, ke MQTT) tidak menyala otomatis:
```bash
docker compose --profile live up -d simulator-live
```

## Simulator
Bangun image sekali:
```bash
docker build -f src/simulator/Dockerfile -t pid-sim .
```

Mode berkas (tanpa MQTT atau Kafka). Cocok untuk anggota tim yang mengerjakan ETL, data quality, SQL, dan dashboard:
```bash
docker run --rm -v "$PWD/data:/app/data" pid-sim backfill --sink file --out data/out
```
Keluaran: `data/out/messages.jsonl` (pesan sesuai urutan kirim), `data/out/truth_log.jsonl` (log kebenaran data kotor), dan
`data/out/meta.json` (ringkasan, termasuk jumlah data kotor yang disisipkan per jenis).

Data contoh kecil sudah ada di `data/sample/`:
- `week_900s.jsonl`: 7 hari penuh dengan 1 pesan per 15 menit per perangkat, menampilkan tren degradasi CNC-01 dan CNC-02.
- `last3h_30s.jsonl`: 3 jam terakhir dengan resolusi 30 detik.
- `*_truth_log.jsonl` dan `*_meta.json`: log kebenaran dan ringkasan pasangannya.

Backfill 7 hari langsung ke MongoDB (butuh `docker compose up -d mongo`):
```bash
docker run --rm --network pid-d-001_default -e MONGO_URI=mongodb://mongo:27017 -v "$PWD/data:/app/data" pid-sim backfill --sink mongo --out data/out
```

## Skema pesan
```json
{"device_id":"CNC-07-VIB","device_type":"vibration","machine_id":"CNC-07",
 "timestamp":"2026-11-20T09:15:02Z","seq":10452,
 "data":{"vibration_rms_mms":3.8,"peak_g":1.2}}
```
`seq` naik per perangkat. Untuk penghitung produksi (`PRD-xx`), satu perangkat mengirim dua pesan per tick (satu per mesin),
sehingga `seq` tetap unik per `device_id`. Topik MQTT: `factory/cnc/{machine_id}/{device_type}`.

## Pembagian peran
Lihat `docs/PEMBAGIAN_TUGAS.md`.

## Penggunaan AI
Dicatat di `laporan.md` (bagian pernyataan penggunaan AI). Kerangka simulator dan compose dasar disusun dengan bantuan Claude Code
dan diadaptasi dari modul praktikum PID (Kafka KRaft, bridge MQTT ke Kafka).
