# Laporan Proyek Akhir PID-D-001: Pipeline Data Predictive Maintenance CNC

Topik 2, Varian A. Kelompok: Rizky Mardhani (koordinator), Zahra Azalea Siregar, Azzam Galen Crosdiyanto.

> Status kerangka: bagian 1, 2, 3, dan 8 sudah diisi dari sisi infrastruktur (Rizky). Bagian bertanda **[ISI]** diisi pemiliknya.
> Bagian 4 sampai 7 butuh hasil dari sistem yang berjalan, jadi diisi setelah semua komponen jadi.

## 1. Arsitektur dan alur data

```
Simulator --MQTT--> Mosquitto --bridge--> Kafka (topik cnc.raw) --+--> consumer --> MongoDB (data mentah)
   |                                                              +--> Spark Structured Streaming --> PostgreSQL (rt_agg, rt_alert)
   +-- backfill 7 hari langsung ke MongoDB
MySQL (master data) + MongoDB --Airflow (Pandas: data quality, health index, RUL)--> PostgreSQL star schema --> Grafana
```

Seluruh sistem berjalan dengan satu perintah (`docker compose up -d --build`) dan terdiri atas 15 layanan.

| Komponen | Peran | Pilihan dan alasan |
|---|---|---|
| Simulator (Python) | membangkitkan pesan sensor 10 mesin CNC, dengan data kotor sengaja disisipkan | deterministik (seed 42), memiliki log kebenaran untuk mengukur data quality |
| Mosquitto (MQTT) | titik masuk pesan perangkat | protokol ringan yang lazim di IoT |
| Bridge MQTT ke Kafka | meneruskan payload mentah tanpa mengubah isi | data mentah tetap utuh untuk dianalisis ulang; kunci pesan = `device_id` agar urutan per perangkat terjaga |
| Kafka (KRaft, 3 partisi) | log pesan tahan lama, melayani dua konsumen | memisahkan produsen dari konsumen; tanpa ZooKeeper |
| Consumer Kafka ke MongoDB | menyimpan data mentah apa adanya | skema longgar cocok untuk data kotor; commit offset setelah tulis (at-least-once) |
| Spark Structured Streaming | agregat berjendela (1 dan 10 menit) dan alert real-time | watermark 2 menit untuk pesan terlambat, deduplikasi (`device_id`, `seq`) |
| PostgreSQL | warehouse star schema, tabel `rt_*` real-time | SQL analitik, dibaca langsung Grafana |
| MySQL | master data (mesin, perangkat, ambang, jadwal servis) | data referensi relasional kecil |
| Airflow (LocalExecutor) | ETL batch tiap jam: Mongo, data quality, HI dan RUL, star schema | DAG terdokumentasi dan bisa diulang |
| Grafana | dashboard real-time dan historis | datasource PostgreSQL terpasang otomatis |

**Alur real-time.** Simulator mengirim 1 pesan per detik per perangkat ke MQTT. Bridge meneruskan ke Kafka. Dua konsumen membaca topik yang sama:
consumer menulis dokumen mentah ke MongoDB, dan Spark menghitung rata-rata dan maksimum per jendela 1 dan 10 menit. Alert real-time muncul bila
rata-rata getaran 1 menit melewati 7,1 mm/s atau suhu melewati 90 C. Memakai rata-rata 1 menit (bukan satu sampel) membuat satu spike tidak memicu alert.

**Alur batch.** Backfill 7 hari ditulis langsung ke MongoDB saat sistem pertama kali dinyalakan, lalu simulator live melanjutkan tren degradasi yang sama
(nomor `seq` dan waktu menyambung, disimpan di `data/out/live_state.json` agar restart tidak memakai nomor ganda). DAG Airflow berjalan tiap jam:
mengambil data dari MongoDB, mendeteksi dan membersihkan data kotor, menghitung fitur per jam, health index, dan RUL, lalu memuat ke star schema (upsert, aman diulang).
Tugas `dq_gate` menggagalkan run bila persentase data kotor harian melewati batas wajar.

**Alasan satu topik Kafka dan dua konsumen.** Jalur data mentah (MongoDB) dan jalur real-time (Spark) tidak saling bergantung: Spark boleh mati tanpa kehilangan data mentah.

## 2. Perangkat dan skema pesan

25 perangkat untuk 10 mesin (CNC-01 sampai CNC-10):

| Perangkat | Jumlah | Isi `data` | Frekuensi |
|---|---|---|---|
| `CNC-xx-VIB` (getaran) | 10 | `vibration_rms_mms`, `peak_g` | 1 pesan per detik |
| `CNC-xx-SPN` (spindel) | 10 | `spindle_temp_c`, `rpm`, `load_pct` | 1 pesan per detik |
| `PRD-0k` (penghitung produksi) | 5 | `parts_count`, `status` (RUN, IDLE, DOWN) | 1 pesan per mesin per detik; `PRD-0k` mencakup mesin 2k-1 dan 2k |

```json
{"device_id":"CNC-07-VIB","device_type":"vibration","machine_id":"CNC-07",
 "timestamp":"2026-11-20T09:15:02Z","seq":10452,
 "data":{"vibration_rms_mms":3.8,"peak_g":1.2}}
```
`seq` naik per perangkat dan unik per `device_id`. Topik MQTT: `factory/cnc/{machine_id}/{device_type}`. Rentang valid: getaran 0 sampai 25 mm/s, suhu 0 sampai 150 C,
rpm 0 sampai 12000, beban 0 sampai 100 persen.

**Skenario (`config/scenario.yaml`).** Tiga mesin bertema, tujuh lainnya normal:
- CNC-01 (mesin A): getaran naik terus lalu mesin DOWN pada jam ke-132.
- CNC-02 (mesin B): getaran naik, masih RUN di akhir data dengan RUL sekitar 40 jam.
- CNC-03 (mesin C): sehat, tetapi banyak spike getaran (jebakan: spike tidak boleh dianggap kerusakan).

**Data kotor yang disisipkan** (peluang per pesan): `out_of_range` 2 persen, `bad_status` 3 persen, `duplicate` 2 persen, `late` 3 persen (terlambat 5 sampai 90 detik, sebagian 400 detik).
Setiap penyisipan dicatat di log kebenaran (`truth_log.jsonl`), dasar perhitungan "disisipkan vs tertangkap" di bagian 4.

## 3. Star schema **[ISI: Azzam]**
Diagram tabel (dim_machine, dim_sensor, dim_time, dim_failure_type, fact_machine_hourly, fact_alert), grain tiap tabel fakta, kunci, dan alasan pilihan.
Tiga pertanyaan analitik dan query-nya (`src/sql/03_queries.sql`). Tabel operasional `rt_agg`, `rt_alert`, dan `dq_daily` berada di luar model dimensional; jelaskan alasannya.

## 4. Data quality: disisipkan vs tertangkap **[ISI: Zahra, angka dari `src/etl/run_sample.py`]**
Tabel per jenis (`disisipkan`, `tertangkap`, `benar`, `salah_tangkap`, `terlewat`) pada `week_900s` dan `last3h_30s`, dan penjelasan selisih,
terutama mengapa `late` hanya sebagian tertangkap pada data berjeda 15 menit (keterlambatan 5 sampai 90 detik tidak mengubah urutan `seq`).
Kaitkan dengan watermark Spark pada sistem real-time.

## 5. Tantangan signature: health index dan RUL **[ISI: Zahra]**
Rumus HI (bobot 0,5 getaran, 0,3 suhu, 0,2 beban; referensi sehat dan titik kritis per komponen), status (di atas 70 sehat, 40 sampai 70 waspada, di bawah 40 kritis).
Metode RUL: regresi linear atas rata-rata getaran per jam selama 48 jam, syarat minimal 36 titik, slope positif, R kuadrat minimal 0,6, alert bila RUL di bawah 48 jam.
Hasil CNC-01, CNC-02, CNC-03, dan keputusan desain (jam IDLE dikeluarkan dari regresi; jam DOWN diberi HI 0) beserta bukti angka sebelum dan sesudah.

## 6. Tiga temuan berbasis data **[ISI: Azzam, setelah warehouse terisi]**
Tiga temuan dari query dan dashboard, masing-masing dengan angka dan tangkapan layar.

## 7. Dashboard dan demo **[ISI: Rizky setelah sistem beku]**
Tangkapan layar dan penjelasan setiap panel Grafana (`src/dashboard/cnc_overview.json`) serta alur demo video.

## 8. Reprodusibilitas
1. Prasyarat: Docker dan Docker Compose, RAM Docker minimal 8 GB, internet saat pertama kali membangun image.
2. `docker compose up -d --build` (opsional `cp .env.example .env`; semua variabel punya nilai bawaan).
3. Layanan: Grafana http://localhost:3000, Airflow http://localhost:8080 (akun lokal admin/admin).
4. Mengulang dari nol: `docker compose down -v`.
5. Bila port 3306 atau 5432 sudah dipakai, ubah `MYSQL_PORT` dan `POSTGRES_PORT` di `.env`.

Yang sudah diuji: seluruh stack dinaikkan dari nol di Docker (Windows), alur data lengkap berjalan, restart tiap tahap tidak menggandakan data, dan DAG sukses.
**[ISI: setelah uji di mesin lain dan Mac mini]**

## 9. Pernyataan penggunaan AI
Alat: Claude Code (Anthropic).

| Bagian | Peran AI | Yang dilakukan manusia |
|---|---|---|
| Kerangka repo, simulator, bridge, consumer, job Spark, docker-compose, pipeline ETL, DAG, dashboard Grafana | AI menulis draf dan menjalankan pengujian di Docker | Rizky menentukan arsitektur dan skenario, meninjau hasil, dan menjalankan di lingkungan sendiri |
| Draf modul data quality, fitur, HI dan RUL (`src/etl`) | AI menulis draf awal dan tes | **[ISI: Zahra, apa yang dipelajari, diubah, dan dijelaskan sendiri]** |
| Draf skema star schema, master data, query (`src/sql`) | AI menulis draf awal | **[ISI: Azzam, apa yang dipelajari, diubah, dan dijelaskan sendiri]** |

Kerangka simulator dan compose dasar diadaptasi dari modul praktikum PID (Kafka KRaft, bridge MQTT ke Kafka). Semua anggota harus bisa menjelaskan komponen yang di-commit atas akunnya.
