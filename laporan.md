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

## 4. Data quality: disisipkan vs tertangkap

Angka di tabel didapat dengan membandingkan data hasil deteksi dengan truth log. Pencocokannya memakai `device_id`, `seq`, dan jenis data kotor. Jumlah `disisipkan` sesuai dengan `dirty_inserted` di metadata.

| Dataset | Jenis | Disisipkan | Tertangkap | Benar | Salah tangkap | Terlewat |
|---|---|---:|---:|---:|---:|---:|
| `week_900s` | out_of_range | 339 | 343 | 339 | 0 | 0 |
| `week_900s` | bad_status | 195 | 198 | 195 | 0 | 0 |
| `week_900s` | duplicate | 379 | 379 | 379 | 0 | 0 |
| `week_900s` | late | 596 | 83 | 83 | 0 | 513 |
| `last3h_30s` | out_of_range | 168 | 170 | 168 | 0 | 0 |
| `last3h_30s` | bad_status | 104 | 107 | 104 | 0 | 0 |
| `last3h_30s` | duplicate | 222 | 222 | 222 | 0 | 0 |
| `last3h_30s` | late | 329 | 252 | 252 | 0 | 77 |

Jumlah tangkapan `out_of_range` dan `bad_status` sedikit lebih besar daripada jumlah yang disisipkan. Penyebabnya, pesan duplikat dari pesan kotor ikut memiliki nilai yang salah. Pesan tambahan itu tetap cocok dengan truth log, jadi tidak dihitung sebagai salah tangkap.

Pesan terlambat ditandai jika `seq`-nya lebih kecil daripada `seq` terbesar yang sudah datang dari perangkat yang sama. Baris duplikat tidak dihitung sebagai `late`; salinan ulang itu sudah dikategorikan sebagai `duplicate` dan tidak menambah tangkapan `late`. Pada `week_900s`, pesan dikirim tiap 15 menit, sedangkan keterlambatannya biasanya hanya 5–90 detik. Akibatnya, banyak pesan terlambat masih datang sebelum pesan berikutnya dan urutan `seq` terlihat normal. Hanya 83 dari 596 pesan terlambat yang bisa dideteksi. Pada `last3h_30s`, jarak pesannya 30 detik, jadi lebih banyak pesan terlambat datang setelah pesan berikutnya. Sebanyak 252 dari 329 berhasil dideteksi. Perbedaan ini berasal dari jarak pengiriman data, bukan kesalahan hitung.

Di sistem real-time, pesan dikirim setiap detik, jadi keterlambatan 5–90 detik lebih mudah mengubah urutan kedatangan. Spark memakai watermark untuk memberi waktu tambahan bagi pesan yang terlambat. Jika pesan baru datang setelah batas watermark, pesan itu mungkin tidak lagi masuk ke hasil agregat.

## 5. Tantangan signature: health index dan RUL

HI dihitung untuk setiap mesin pada setiap jam. Makin besar nilai sensor dibanding kondisi sehat, makin besar penalti yang diberikan:
`P = clamp((nilai - referensi_sehat) / (titik_kritis - referensi_sehat) * 100, 0, 100)`.
Setelah itu, `HI = 100 - (0,5*Pv + 0,3*Pt + 0,2*Pl)`.

| Sensor | Bobot | Kondisi sehat | Titik kritis |
|---|---:|---:|---:|
| Getaran (rata-rata per jam) | 0,5 | 2,0 mm/s | 7,1 mm/s |
| Suhu spindle | 0,3 | 60 C | 90 C |
| Beban | 0,2 | 70% | 100% |

HI di atas 70 berarti sehat, 40–70 berarti waspada, dan di bawah 40 berarti kritis.
Kalau nilai sensor untuk suatu komponen kosong, penalti komponen itu dianggap 0. Jadi nilai kosong tidak menurunkan HI.

RUL memperkirakan berapa jam lagi sampai getaran mencapai 7,1 mm/s. Perhitungannya memakai regresi linear dari rata-rata getaran per jam selama 48 jam terakhir. Dibutuhkan minimal 36 jam data yang layak, tren harus naik, dan R kuadrat harus minimal 0,6. Rumusnya `(7,1 - getaran_perkiraan_sekarang) / slope`. Jika hasilnya di bawah 48 jam, sistem memberi alert maintenance.

### HI rata-rata per hari (`week_900s`)

| Tanggal UTC | CNC-01 | CNC-02 | CNC-03 |
|---|---:|---:|---:|
| 2026-11-26 | 98,8 | 99,9 | 100,0 |
| 2026-11-27 | 90,9 | 96,0 | 100,0 |
| 2026-11-28 | 81,2 | 90,6 | 95,8 |
| 2026-11-29 | 69,2 | 83,4 | 100,0 |
| 2026-11-30 | 56,9 | 79,5 | 100,0 |
| 2026-12-01 | 23,3 | 69,4 | 100,0 |
| 2026-12-02 | 0,0 | 64,7 | 100,0 |
| 2026-12-03 | 100,0 | 55,3 | 100,0 |

CNC-01 memiliki 36 jam dengan `down_minutes >= 30`. Jika hanya memakai nilai sensor, HI pada jam-jam itu menjadi 100 karena getaran dan suhu rendah saat mesin mati. Aturan DOWN mengubah HI menjadi 0, supaya mesin yang berhenti tidak terlihat sehat. Baris 2026-12-03 hanya berisi jam 00:00 dan datanya belum lengkap; saat itu baru ada satu pesan dan tercatat 15 menit DOWN. Karena belum mencapai ambang 30 menit, HI dihitung dari sensor dan menjadi 100. Ini bukan berarti mesin sudah pulih. DAG Airflow hanya memproses jam yang sudah penuh.

### RUL pada waktu terakhir (2026-12-03 00:00 UTC)

| Mesin | Titik valid dari 48 jam | Slope | R kuadrat | RUL | Status / alert |
|---|---:|---:|---:|---:|---|
| CNC-01 | 8 | — | — | stabil (data kurang) | stabil / tidak ada |
| CNC-02 | 38 | 0,026749 | 0,931550 | 40,1 jam | terhitung / ada |
| CNC-03 | 40 | -0,001186 | 0,054139 | stabil | stabil / tidak ada |

Jam dengan total IDLE dan DOWN lebih dari 10 menit tidak dipakai untuk regresi. Saat mesin diam, getaran bisa turun dan membuat tren terlihat lebih baik dari kondisi sebenarnya. Pada CNC-02, jika jam IDLE tetap dipakai (tetapi jam DOWN tetap dikeluarkan), ada 46 titik dan R kuadrat hanya 0,173044. Nilai ini tidak memenuhi syarat 0,6, jadi RUL tidak bisa dihitung. Setelah jam IDLE dan DOWN dikeluarkan, tersisa 38 titik. R kuadrat naik menjadi 0,931550 dan RUL menjadi 40,1 jam, sehingga alert aktif.

CNC-01 hanya punya 8 titik valid dari 48 jam terakhir, kurang dari syarat 36 titik, jadi RUL-nya stabil. CNC-03 juga tidak mendapat alert: tren getarannya tidak naik (slope -0,001186) dan R kuadratnya hanya 0,054139. Rata-rata HI CNC-03 tetap tinggi, yaitu 95,8–100,0.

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
Alat AI yang digunakan Zahra: Copilot SDK di VS Code.

| Bagian | Peran AI | Yang dilakukan manusia |
|---|---|---|
| Kerangka repo, simulator, bridge, consumer, job Spark, docker-compose, pipeline ETL, DAG, dashboard Grafana | AI menulis draf dan menjalankan pengujian di Docker | Rizky menentukan arsitektur dan skenario, meninjau hasil, dan menjalankan di lingkungan sendiri |
| Draf modul data quality, fitur, HI dan RUL (`src/etl`) | Copilot SDK di VS Code membantu memeriksa dan memperbaiki kode, menambah tes, serta menyiapkan penjelasan hasil | Zahra mempelajari, menguji, dan menyesuaikan draf, lalu memeriksa angka pada data contoh |
| Draf skema star schema, master data, query (`src/sql`) | AI menulis draf awal | **[ISI: Azzam, apa yang dipelajari, diubah, dan dijelaskan sendiri]** |

Kerangka simulator dan compose dasar diadaptasi dari modul praktikum PID (Kafka KRaft, bridge MQTT ke Kafka). Semua anggota harus bisa menjelaskan komponen yang di-commit atas akunnya.
