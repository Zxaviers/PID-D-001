# Laporan Proyek Akhir PID-D-001: Pipeline Data Predictive Maintenance CNC

Topik 2, Varian A. Kelompok: Rizky Mardhani (koordinator), Zahra Azalea Siregar, Azzam Galen Crosdiyanto.

> Status: semua bagian sudah terisi.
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

## 3. Star schema

Warehouse memakai model dimensional (star schema) dengan empat tabel dimensi dan dua tabel fakta. Dua fakta berbagi dimensi `dim_machine` dan `dim_time`, sehingga pertanyaan downtime, alert, health index, dan availability bisa dijawab dari satu model yang konsisten. DDL ada di `src/sql/01_star_schema.sql`; master data pendukung ada di MySQL (`src/sql/02_master_mysql.sql`).

**Diagram tabel.**

```
                 +---------------------+          +----------------------+
                 |     dim_machine     |          |       dim_time       |
                 |  PK machine_key     |          |  PK time_key         |
                 |  UQ machine_id      |          |  UQ ts_hour          |
                 +----------+----------+          +----------+-----------+
                            |                                |
        +-------------------+----------------+               |
        |                                    |               |
+-------v--------+                 +---------v---------------+ |
|   dim_sensor   |                 |  fact_machine_hourly    | |
| PK sensor_key  |                 |  PK (machine_key,       |<+
| FK machine_key |                 |      time_key)          |
| UQ (device_id, |                 |  ukuran: vib, temp,     |
|     machine_key)|                |  load, parts, menit,    |
+----------------+                 |  HI, RUL                |
                                   +-------------------------+
                                              |
+----------------------+          +-----------v-------------+
|  dim_failure_type    |          |        fact_alert       |
| PK failure_type_key  |<---------|  PK alert_key           |
| UQ name              |          |  UQ (machine_key,       |
+----------------------+          |      time_key,          |
                                  |      failure_type_key)  |
                                  +-------------------------+
```

**Tabel dimensi dan fakta.**

| Tabel | Jenis | Grain / isi | Kunci | Alasan |
|---|---|---|---|---|
| `dim_machine` | dimensi | satu baris per mesin (CNC-01..CNC-10) | PK `machine_key` (surrogate), UNIQUE `machine_id` | `machine_key` integer kecil dipakai sebagai FK fakta; `machine_id` kunci alami yang dipakai pemuat ETL untuk mencari kunci |
| `dim_sensor` | dimensi | satu baris per perangkat per mesin | PK `sensor_key`, UNIQUE (`device_id`, `machine_key`), FK `machine_key` | satu perangkat bisa terkait lebih dari satu mesin (mis. `PRD-k`), jadi pasangan perangkat-mesin harus unik |
| `dim_time` | dimensi | satu baris per jam penuh (UTC) | PK `time_key` = `YYYYMMDDHH`, UNIQUE `ts_hour` | kunci waktu berupa bilangan bulat yang dihitung langsung, tidak perlu lookup |
| `dim_failure_type` | dimensi | jenis kegagalan/alert (`vibration_critical`, `temp_critical`, `maintenance_due`, `machine_down`) | PK `failure_type_key`, UNIQUE `name` | memisahkan teks jenis alert dari fakta, mengurangi duplikasi |
| `fact_machine_hourly` | fakta | **1 mesin x 1 jam** | PK (`machine_key`, `time_key`) | satu baris per mesin per jam; PK gabungan sekaligus mencegah duplikasi saat ETL diulang |
| `fact_alert` | fakta | **1 alert pada satu jam** | PK `alert_key`, UNIQUE (`machine_key`, `time_key`, `failure_type_key`) | satu alert dicatat saat kondisi mulai (onset), bukan tiap jam |

**Grain dan kunci.** Grain `fact_machine_hourly` adalah satu mesin pada satu jam: seluruh ukuran (`vib_avg`, `temp_avg`, `load_avg`, `parts_count`, `run/idle/down_minutes`, `health_index`, `rul_hours`) berlaku untuk pasangan mesin-jam itu. Grain `fact_alert` adalah satu alert pada satu jam untuk satu jenis kegagalan; `UNIQUE (machine_key, time_key, failure_type_key)` membuat alert yang sama tidak tercatat dua kali ketika ETL diulang. `fact_machine_hourly` memakai PRIMARY KEY gabungan (`machine_key`, `time_key`) sehingga muatan ulang cukup di-upsert (`ON CONFLICT ... DO UPDATE`) tanpa menggandakan data — sifat idempoten yang penting karena DAG berjalan tiap jam dan boleh diulang.

**Alasan `time_key = YYYYMMDDHH`.** Kunci waktu dihitung dari `ts_hour` (mis. 2026-12-03 14:00 UTC menjadi `2026120314`). Pemuat tidak perlu mencari kunci di `dim_time`; cukup menurunkan angka dari timestamp, lalu memakai `ON CONFLICT` bila baris dimensi sudah ada. `ts_hour` tetap disimpan dengan `UNIQUE` sebagai kunci alami untuk verifikasi. Indeks `ix_fmh_time` dan `ix_alert_time` mempercepat filter rentang waktu yang dipakai panel Grafana historis.

**Alasan `dim_sensor` unik pada (`device_id`, `machine_key`) dan tabel `device_machine` di MySQL.** `PRD-k` (penghitung produksi) mencakup dua mesin (mis. `PRD-01` melayani CNC-01 dan CNC-02), sehingga satu `device_id` tidak cukup menjadi kunci tunggal. Karena itu `dim_sensor` unik pada pasangan (`device_id`, `machine_key`) dan di MySQL pemetaan perangkat ke mesin disimpan terpisah di `device_machine` (many-to-many).

**Tabel operasional di luar model dimensional.** `rt_agg` dan `rt_alert` adalah agregat berjendela (1 dan 10 menit) yang ditulis Spark secara real-time, sedangkan `dq_daily` menyimpan metrik data quality harian dari ETL. Ketiganya bersifat operasional: grain-nya berbeda (jendela menit, bukan jam), masa simpannya pendek, dan isinya bukan fakta bisnis tentang mesin yang layak dimodelkan sebagai dimensi-ukuran. Karena itu sengaja tidak dimasukkan ke star schema; DDL-nya dibuat di skrip lain dan tidak memakai awalan `dim_`/`fact_`.

**Tiga pertanyaan analitik** (`src/sql/03_queries.sql`):

1. **Q1a — mesin dengan downtime terbanyak.** Menjumlahkan `down_minutes` per mesin dan mengurutkannya menurun.

   ```sql
   SELECT m.machine_id,
          ROUND(SUM(f.down_minutes), 0) AS total_down_minutes,
          ROUND(SUM(f.down_minutes) / 60.0, 1) AS total_down_hours
   FROM fact_machine_hourly f
   JOIN dim_machine m ON m.machine_key = f.machine_key
   GROUP BY m.machine_id
   ORDER BY total_down_minutes DESC
   LIMIT 5;
   ```

2. **Q1b — mesin dengan alert terbanyak**, dipecah menurut jenis kegagalan. Menjawab mesin mana yang paling sering memicu alert dan jenis apa.

   ```sql
   SELECT m.machine_id,
          t.name AS failure_type,
          COUNT(*) AS jumlah_alert
   FROM fact_alert a
   JOIN dim_machine m ON m.machine_key = a.machine_key
   JOIN dim_failure_type t ON t.failure_type_key = a.failure_type_key
   GROUP BY m.machine_id, t.name
   ORDER BY jumlah_alert DESC, m.machine_id;
   ```

3. **Q2 — tren health index rata-rata per hari per mesin.** Menunjukkan penurunan kondisi mesin dari hari ke hari (rata-rata dan nilai minimum).

   ```sql
   SELECT d.date,
          m.machine_id,
          ROUND(AVG(f.health_index), 1) AS avg_health_index,
          ROUND(MIN(f.health_index), 1) AS min_health_index
   FROM fact_machine_hourly f
   JOIN dim_machine m ON m.machine_key = f.machine_key
   JOIN dim_time d    ON d.time_key = f.time_key
   GROUP BY d.date, m.machine_id
   ORDER BY d.date, m.machine_id;
   ```

4. **Q3 — availability per mesin per hari.** `run_minutes` dibagi total menit teramati (`run + idle + down`) dalam persen; `NULLIF` mencegah pembagian nol pada hari tanpa data.

   ```sql
   SELECT d.date,
          m.machine_id,
          ROUND(100.0 * SUM(f.run_minutes)
                / NULLIF(SUM(f.run_minutes + f.idle_minutes + f.down_minutes), 0), 1) AS availability_pct
   FROM fact_machine_hourly f
   JOIN dim_machine m ON m.machine_key = f.machine_key
   JOIN dim_time d    ON d.time_key = f.time_key
   GROUP BY d.date, m.machine_id
   ORDER BY d.date, m.machine_id;
   ```

Ketiga berkas SQL sudah diuji di Docker lokal: skema membentuk 6 tabel, query berjalan tanpa error pada tabel kosong, dan master data MySQL berisi 10 mesin, 25 perangkat, 30 pemetaan perangkat-mesin, 4 ambang, serta 20 jadwal servis.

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

## 6. Tiga temuan berbasis data

Angka berikut diambil dari gudang data (`fact_machine_hourly`, `fact_alert`, `dq_daily`) setelah DAG `cnc_pipeline` berjalan: 1.680 baris untuk 10 mesin, 27 November sampai 4 Desember 2026. Query yang dipakai ada di `src/sql/03_queries.sql` dan di akhir bagian ini; tangkapan layar dashboard yang mendukung ada di bagian 7.

**Temuan 1: satu mesin menyumbang hampir semua downtime.** CNC-01 mati selama 40,8 jam dengan availability 73,2 persen, sedangkan sembilan mesin lain hanya 1,6 sampai 1,9 jam dengan availability 94 sampai 96 persen. Produksi CNC-01 sebanyak 11.516 pcs, sekitar 4.000 pcs di bawah mesin lain yang rata-rata 15.300 pcs. Artinya kerugian produksi terkonsentrasi pada mesin yang gagal, sehingga perawatan sebaiknya diprioritaskan ke mesin yang tren kesehatannya menurun.

**Temuan 2: getaran rata-rata sudah menandai mesin bermasalah sebelum melewati batas kritis.** Delapan mesin sehat punya getaran rata-rata sekitar 1,76 mm/s dengan maksimum sekitar 2,4. CNC-02 rata-rata 3,76 dengan maksimum 6,99, masih di bawah batas kritis 7,1 tetapi jelas menyimpang. CNC-01 mencapai 7,73, melewati batas. Tren naik pada CNC-02 inilah yang ditangkap perhitungan RUL, dan menghasilkan alert `maintenance_due` dengan sisa umur sekitar 41 jam sebelum mesin mencapai batas kritis.

**Temuan 3: health index memisahkan mesin yang menurun dari mesin sehat tanpa banyak "berisik".** Hanya dua mesin yang pernah turun di bawah 70: CNC-01 (41 jam kritis dan 50 jam waspada) dan CNC-02 (49 jam waspada, tidak pernah kritis). Delapan mesin lain selalu 100, termasuk CNC-03 yang banyak berlonjak sesaat tetapi tidak memicu alert. HI memberi urutan prioritas yang jelas: CNC-01 sudah gagal, CNC-02 perlu dijadwalkan perawatan, mesin lain aman.

```sql
-- temuan 1 dan 2
select m.machine_id,
       round(sum(down_minutes)/60.0,1) as down_jam,
       round(100.0*sum(run_minutes)/nullif(sum(run_minutes+idle_minutes+down_minutes),0),1) as availability_pct,
       sum(parts_count) as produksi,
       round(avg(vib_avg)::numeric,2) as vib_rata,
       round(max(vib_max)::numeric,2) as vib_maks,
       round(min(health_index)::numeric,1) as hi_min
from fact_machine_hourly f join dim_machine m using(machine_key)
group by 1 order by 1;

-- temuan 3
select m.machine_id,
       count(*) filter (where health_index<40) as jam_kritis,
       count(*) filter (where health_index>=40 and health_index<=70) as jam_waspada
from fact_machine_hourly f join dim_machine m using(machine_key)
group by 1 having count(*) filter (where health_index<=70)>0 order by 1;
```

## 7. Dashboard dan demo
Dashboard **CNC Predictive Maintenance** (`src/dashboard/cnc_overview.json`) dimuat otomatis oleh Grafana lewat provisioning, dengan rentang waktu bawaan 8 hari. Sumber datanya satu: PostgreSQL `dwh`. Sembilan panelnya terbagi dua kelompok.

**Real-time (dari Spark, tabel `rt_agg` dan `rt_alert`)**
- *Getaran real-time (rata-rata 1 menit)*: garis tiap mesin; naik tajam bila getaran memburuk.
- *Alert real-time (Spark)*: baris alert saat rata-rata getaran 1 menit melewati 7,1 mm/s atau suhu melewati 90 derajat. Tabel ini kosong bila tidak ada mesin yang melewati ambang saat itu.

**Historis (dari Airflow, star schema)**
- *Health index per mesin (jam)*: CNC-01 turun sampai 0 saat mati; CNC-02 turun perlahan sampai sekitar 52; mesin lain tetap 100.
- *Sisa umur (RUL, jam) dari tren getaran*: hanya mesin dengan tren naik yang tergambar (CNC-02 sekitar 41 jam).
- *Alert historis (warehouse)*: `maintenance_due` untuk CNC-01 dan CNC-02, dan `machine_down` untuk CNC-01.
- *Total downtime per mesin (jam)*, *Availability per mesin (%)*, dan *Produksi per mesin (pcs per jam)*: CNC-01 menonjol dengan downtime 40,8 jam dan availability 73,2 persen.
- *Kualitas data harian*: jumlah data kotor yang tertangkap per jenis dan persentasenya dari `dq_daily`.

![Health index dan RUL](docs/img/dashboard_hi_rul.png)
![Alert historis dan kualitas data](docs/img/dashboard_alert_dq.png)

**Alur demo (video, maksimal 5 menit).** Pembuka dan arsitektur; data mengalir real-time (layanan berjalan, panel getaran dan alert Spark); orkestrasi di Airflow (DAG empat tugas hijau); data quality (bagian 4); HI dan RUL (bagian 5) termasuk CNC-02 yang diperkirakan perlu perawatan dan CNC-03 yang aman walau berlonjak; penutup dengan satu perintah `docker compose up`.
Video demo (maksimal 5 menit): https://drive.google.com/file/d/1NqJz36CNNOMc7q7tLnbQqoQ4DESeeRn-/view

## 8. Reprodusibilitas
1. Prasyarat: Docker dan Docker Compose, RAM Docker minimal 8 GB, internet saat pertama kali membangun image.
2. `docker compose up -d --build` (opsional `cp .env.example .env`; semua variabel punya nilai bawaan).
3. Layanan: Grafana http://localhost:3000, Airflow http://localhost:8080 (akun lokal admin/admin).
4. Mengulang dari nol: `docker compose down -v`.
5. Bila port 3306 atau 5432 sudah dipakai, ubah `MYSQL_PORT` dan `POSTGRES_PORT` di `.env`.

Yang sudah diuji: seluruh stack dinaikkan dari nol di Docker (Windows), alur data lengkap berjalan, restart tiap tahap tidak menggandakan data, dan DAG sukses.
Pengujian kedua di Mac mini (Apple Silicon, arm64, Docker Desktop 10 GB): repo dikloning dari commit terbaru, `docker compose down -v` lalu `up -d --build`; skema star schema terpasang otomatis dari `src/sql/`, backfill 7 hari selesai dalam sekitar satu menit, DAG `cnc_pipeline` sukses dan mengisi 1.680 baris `fact_machine_hourly` untuk 10 mesin beserta alert CNC-01 dan CNC-02.
Pada jaringan yang memakai proxy (jaringan kampus), image perlu mengikuti proxy Docker Desktop; Dockerfile Spark sudah meneruskan proxy itu ke JVM.
Pengujian ketiga di Windows 11 (Docker Desktop 29.10, 12 GB): repo dikloning baru dari GitHub ke folder kosong, hanya `.env` berisi `POSTGRES_PORT` dan `MYSQL_PORT` karena komputer itu sudah punya MySQL dan PostgreSQL lokal, lalu `docker compose up -d --build`. Semua layanan naik, DAG `cnc_pipeline` sukses tanpa galat impor, `fact_machine_hourly` berisi 1.700 baris untuk 10 mesin, `fact_alert` berisi 3 alert, dan `master.machines` berisi 10 mesin.
Video demo direkam Zahra lewat Mac mini lab dengan tunnel SSH, sehingga uji clone bersih di laptop anggota lain tidak dilakukan. Reproduksibilitas diuji di tiga lingkungan di atas.

## 9. Pernyataan penggunaan AI
Alat AI yang digunakan Rizky: Claude Code. Alat AI yang digunakan Zahra: Copilot SDK di VS Code. Draf awal `src/etl` (Zahra) dan `src/sql` (Azzam) disiapkan Rizky dengan bantuan Claude Code, lalu diberikan kepada masing-masing untuk dibaca, diuji, diubah, dan di-commit dari akun sendiri.

| Bagian | Peran AI | Yang dilakukan manusia |
|---|---|---|
| Kerangka repo, simulator, bridge, consumer, job Spark, docker-compose, pipeline ETL, DAG, dashboard Grafana | AI menulis draf dan menjalankan pengujian di Docker | Rizky menentukan arsitektur dan skenario, meninjau hasil, dan menjalankan di lingkungan sendiri |
| Draf modul data quality, fitur, HI dan RUL (`src/etl`) | Copilot SDK di VS Code membantu memeriksa dan memperbaiki kode, menambah tes, serta menyiapkan penjelasan hasil | Zahra mempelajari, menguji, dan menyesuaikan draf, lalu memeriksa angka pada data contoh |
| Draf skema star schema, master data, query (`src/sql`) | Claude Code menulis draf awal | Saya membaca ulang ketiga berkas, menguji DDL dan query di Docker lokal (PostgreSQL 16 dan MySQL), memastikan 6 tabel, master data (10 mesin, 25 perangkat), dan tiga query berjalan tanpa error, lalu mempelajari keputusan desain (grain, PK gabungan, `time_key`, `device_machine`) agar bisa dijelaskan sendiri saat tanya jawab. |

Kerangka simulator dan compose dasar diadaptasi dari modul praktikum PID (Kafka KRaft, bridge MQTT ke Kafka). Semua anggota harus bisa menjelaskan komponen yang di-commit atas akunnya.
