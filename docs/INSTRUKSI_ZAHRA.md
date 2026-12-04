# Instruksi Zahra: Data Quality, Health Index, RUL, dan Laporan Analisis

Baca dulu `docs/MULAI_DI_SINI.md` (persiapan Git dan data contoh).

Folder milikmu: `src/etl/` (hanya modul Python di bawah; DAG Airflow dan konsumer Kafka dikerjakan Rizky).
Semua dikerjakan di laptop sendiri, tanpa Mac mini, memakai `data/sample/`.

> **Status: draf kode sudah tersedia dari Rizky (di paket zip). Baca `BACA_DULU_ZAHRA.md` di paket lebih dulu; dokumen ini adalah spesifikasi di balik draf itu.**

## Tujuan
Menulis modul Python yang (1) mendeteksi dan menangani 4 jenis data kotor, (2) menghitung health index (HI) dan sisa umur (RUL),
lalu (3) menghasilkan angka "disisipkan vs tertangkap". Nanti Rizky memanggil modulmu dari DAG Airflow di Mac mini.

## Persiapan
```bash
cd PID-D-001
python -m venv .venv
# Windows: .venv\Scripts\activate     Mac/Linux: source .venv/bin/activate
pip install pandas numpy pytest
```

## Tugas 1: Muat dan deteksi data kotor (`src/etl/dq.py`)
Fungsi yang diminta (nama fungsi dan kolom harus persis seperti ini karena DAG Airflow memanggilnya; tulis docstring singkat):

1. `load_messages(path) -> DataFrame`: baca JSONL, ratakan `data.*` menjadi kolom (`vibration_rms_mms`, `peak_g`, `spindle_temp_c`,
   `rpm`, `load_pct`, `parts_count`, `status`). Ubah `timestamp` menjadi datetime UTC. Simpan urutan baris asli di kolom `arrival_idx`.
2. `flag_dirty(df) -> DataFrame`: tambah kolom boolean, satu per jenis:
   | Kolom | Aturan |
   |---|---|
   | `is_out_of_range` | `vibration_rms_mms` di luar 0 sampai 25; `spindle_temp_c` di luar 0 sampai 150; `rpm` di luar 0 sampai 12000; `load_pct` di luar 0 sampai 100 |
   | `is_bad_status` | `status` bukan tepat salah satu dari `RUN`, `IDLE`, `DOWN` (huruf besar-kecil dan spasi dihitung salah) |
   | `is_duplicate` | pasangan (`device_id`, `seq`) sudah muncul sebelumnya; baris kedua dan seterusnya yang ditandai |
   | `is_late` | untuk perangkat yang sama, `seq` lebih kecil dari `seq` terbesar yang sudah tiba lebih dulu (urutkan menurut `arrival_idx`) |
3. `clean(df) -> DataFrame`: buang baris `is_out_of_range` dan `is_duplicate`, normalisasi `status` (`run`/`Running`/`RUN ` menjadi `RUN`,
   `idle` menjadi `IDLE`, `down`/`Down`/`stopped` menjadi `DOWN`), lalu urutkan menurut `timestamp` (event time). Pesan terlambat
   tetap dipakai, hanya diurutkan ulang. Keluarannya data bersih.
4. `dq_report(df, truth_path) -> DataFrame`: bandingkan dengan log kebenaran (`week_900s_truth_log.jsonl`). Satu baris per jenis dengan kolom
   `disisipkan`, `tertangkap`, `benar` (cocok dengan log), `salah_tangkap` (false positive), `terlewat`. Cocokkan lewat (`device_id`, `seq`, jenis).
   Catatan: pesan duplikat dicatat di log dengan (`device_id`, `seq`) sama dengan aslinya.

Hasil yang diharapkan di `week_900s.jsonl` (pesan per 15 menit):
| Jenis | Disisipkan | Tertangkap | Cocok dengan log (benar) | Salah tangkap |
|---|---|---|---|---|
| `out_of_range` | 339 | 343 | 339 | 0 |
| `bad_status` | 195 | 198 | 195 | 0 |
| `duplicate` | 379 | 379 | 379 | 0 |
| `late` | 596 | **83** | 83 | 0 |

Selisih kecil pada `out_of_range` dan `bad_status` (343 vs 339, 198 vs 195) terjadi karena pesan duplikat dari pesan yang sudah kotor ikut ditandai; kuncinya (`device_id`, `seq`) sama, jadi `benar` tetap penuh.

Kolom `disisipkan` harus sama dengan `dirty_inserted` di `week_900s_meta.json`.

Kenapa `late` jauh lebih sedikit: pesan terlambat hanya terlihat dari urutan `seq` bila keterlambatannya lebih lama dari jeda antar pesan
perangkat itu. Di berkas ini jedanya 15 menit, sedangkan keterlambatan umumnya 5 sampai 90 detik, jadi sebagian besar pesan terlambat tetap
masuk berurutan dan tidak bisa dikenali dari urutan kedatangan. Itu bukan kesalahan kodemu. Cobalah juga pada `last3h_30s.jsonl` (jeda 30 detik),
bandingkan hasilnya (di berkas itu 252 dari 329 pesan terlambat tertangkap), dan tulis penjelasannya di laporan. Pada sistem sebenarnya (1 pesan per detik) keterlambatan 5 sampai 90 detik pasti
mengacaukan urutan, dan Spark memakai watermark untuk itu. Ini bahan analisis yang bagus untuk `laporan.md`.

## Tugas 2: Fitur per jam (`src/etl/features.py`)
`hourly(clean_df) -> DataFrame` dengan satu baris per mesin per jam, kolom `machine_id, ts_hour, vib_avg, vib_max, temp_avg, load_avg, parts_count, run_minutes, idle_minutes, down_minutes`:
rata-rata dan maksimum `vibration_rms_mms`, rata-rata `spindle_temp_c` dan `load_pct`,
selisih `parts_count` (produksi per jam), dan menit RUN, IDLE, DOWN (jumlah pesan status dikali jeda tipikal antar pesan, maksimal 60 menit per jam).

## Tugas 3: Health index dan RUL (`src/etl/health.py`)
**Health index** per mesin per jam, dari data bersih:
```
HI = 100 - (0.5*Pv + 0.3*Pt + 0.2*Pl)
P = clamp( (nilai - referensi_sehat) / (titik_kritis - referensi_sehat) * 100, 0, 100 )
```
| Komponen | Bobot | Referensi sehat | Titik kritis | Nilai yang dipakai |
|---|---|---|---|---|
| Getaran (Pv) | 0.5 | 2.0 mm/s | 7.1 mm/s | rata-rata getaran per jam |
| Suhu spindle (Pt) | 0.3 | 60 C | 90 C | rata-rata suhu per jam |
| Beban (Pl) | 0.2 | 70 persen | 100 persen | rata-rata beban per jam |
Status: HI di atas 70 = sehat, 40 sampai 70 = waspada, di bawah 40 = kritis.

**RUL** per mesin, pada waktu tertentu:
1. Ambil rata-rata getaran per jam selama 48 jam terakhir (data bersih saja).
2. Syarat data: minimal 36 dari 48 titik jam tersedia. Kalau kurang, RUL = "stabil".
3. Regresi linear (`numpy.polyfit` derajat 1). Syarat: slope positif dan R kuadrat minimal 0.6. Kalau tidak, RUL = "stabil".
4. `RUL_jam = (7.1 - nilai_fit_sekarang) / slope`. Kalau `RUL_jam < 48`, tandai alert maintenance due.

Catatan: data contoh `week_900s` berresolusi 15 menit, jadi tiap jam ada 4 pesan. Itu cukup untuk rata-rata per jam.

**Dua aturan tambahan yang ditemukan saat menguji data contoh (draf sudah menerapkannya; kamu harus bisa menjelaskan alasannya):**
- Regresi RUL hanya memakai jam yang menit IDLE ditambah DOWN-nya tidak lebih dari 10. Getaran turun saat mesin diam, jadi jam seperti itu merusak tren. Tanpa aturan ini R kuadrat CNC-02 hanya 0,16 (RUL "stabil"); dengan aturan ini 0,93 dan RUL sekitar 40 jam.
- Jam saat mesin DOWN 30 menit atau lebih diberi HI = 0. Tanpa ini mesin yang sudah rusak malah ber-HI 100 karena getaran, suhu, dan bebannya rendah.

## Tugas 4: Tes (`src/etl/test_*.py`)
Tulis tes pytest sederhana, minimal:
- Satu tes per jenis data kotor memakai beberapa baris buatan tangan.
- Satu tes HI: mesin dengan getaran 2.0, suhu 60, beban 70 harus HI = 100; getaran 7.1, suhu 90, beban 100 harus HI = 0.
- Satu tes RUL: data sintetis naik linear harus memberi RUL sesuai hitungan manual; data datar harus "stabil".
Jalankan dengan `pytest src/etl`.

## Hasil yang harus ada saat selesai
1. Fungsi di atas, dengan tes yang lulus, di-commit atas akunmu.
2. Skrip `src/etl/run_sample.py` yang membaca `data/sample/week_900s.jsonl`, lalu mencetak tabel `dq_report`, HI per hari untuk CNC-01, CNC-02, CNC-03, dan RUL CNC-02 pada waktu terakhir. Hasil yang masuk akal:
   - CNC-01: HI turun terus dan mesin DOWN di hari ke-6.
   - CNC-02: RUL di bawah 48 jam di akhir data (sekitar 40 jam).
   - CNC-03: tidak ada alert maintenance walaupun banyak spike (itu jebakan data kotor).
3. Tangkapan layar atau salinan keluaran skrip itu, dikirim ke Azzam untuk dimasukkan ke `laporan.md`.

## Bagian laporan untukmu
Tulis di `laporan.md` (koordinasi dengan Azzam, tulis di bagian sendiri atau kirim teksnya ke Azzam):
- Ringkasan data quality: tabel disisipkan vs tertangkap per jenis, dan penjelasan bila ada selisih.
- Hasil tantangan signature: cara HI dan RUL dihitung, serta hasil CNC-01, CNC-02, dan CNC-03.
- Narasi demo (kamu narator video): siapkan teks 1 menit untuk bagian data quality dan RUL.

## Urutan pengerjaan yang disarankan
Tugas 1 (data kotor), lalu Tugas 4 untuk bagian itu, lalu Tugas 2, Tugas 3, dan terakhir `run_sample.py`.
Setelah Tugas 1 selesai, kabari Rizky agar bisa mulai menyambungkan ke Airflow.


---
# Pembaruan 4 Des: DAG dan pemuatan warehouse diambil alih Rizky

Untuk mengejar tenggat 6 Des, **DAG Airflow, `src/etl/pipeline.py` (ambil dari Mongo, panggil fungsimu, muat ke warehouse), dan konsumer Kafka dikerjakan Rizky**.
Kamu tidak perlu menyentuh Airflow, Docker, atau Postgres sama sekali. Jatahmu tinggal empat berkas murni Python/pandas, diuji dengan `pytest` di laptopmu:

| Berkas | Yang harus ada (nama fungsi dan kolom tepat, karena Rizky memanggilnya) |
|---|---|
| `src/etl/dq.py` | `load_messages(path_or_docs) -> DataFrame`, `flag_dirty(df)` (menambah kolom boolean `is_out_of_range`, `is_bad_status`, `is_duplicate`, `is_late`), `clean(df)`, `dq_report(df, truth_path=None) -> DataFrame` (kolom `jenis`, `tertangkap`; dengan log kebenaran ditambah `disisipkan`, `benar`, `salah_tangkap`, `terlewat`) |
| `src/etl/features.py` | `hourly(clean_df) -> DataFrame` per mesin per jam: `machine_id, ts_hour, vib_avg, vib_max, temp_avg, load_avg, parts_count, run_minutes, idle_minutes, down_minutes` |
| `src/etl/health.py` | `health_index(hourly_df) -> DataFrame` (tambah kolom `health_index` dan `hi_status`), `rul(hourly_df, as_of=None) -> DataFrame` (`machine_id, as_of, rul_hours, slope, r2, status, alert`), dan `rul_series(hourly_df)` (RUL tiap jam, dipakai DAG) sesuai Tugas 3 |
| `src/etl/__init__.py` | berkas kosong |

Detail kolom dan aturan ada di Tugas 1 sampai 4 di atas. Selain kode, tugasmu: angka data quality dan hasil RUL untuk `laporan.md` (bagian 4 dan 5) dan refleksimu.
Bila ada kolom yang perlu kamu ubah, kabari Rizky dulu supaya DAG tidak rusak.

Draf lengkap modulmu (`dq.py`, `features.py`, `health.py`, tes, `run_sample.py`) sudah disiapkan Rizky dengan bantuan Claude Code di paket zip yang dikirim Rizky.
Cara memakainya ada di `BACA_DULU_ZAHRA.md` di dalam paket itu. Kamu wajib membaca, menjalankan tes,
memahami keputusan desainnya, lalu commit dari akunmu sendiri dan menyebutkannya jujur di bagian penggunaan AI.
