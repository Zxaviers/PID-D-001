# Pembagian Tugas PID-D-001

Rizky memegang semua yang butuh Mac mini (Docker Compose, simulator, bridge, Spark, Airflow dan PostgreSQL berjalan, backfill,
integrasi, demo). Zahra dan Azzam mengerjakan bagian yang bisa dijalankan di laptop sendiri dengan data contoh dari `data/sample/`,
dengan laporan sebagai fokus utama. Setiap anggota meng-commit dari akun GitHub sendiri.

| | Rizky (Mac mini) | Zahra (laptop) | Azzam (laptop) |
|---|---|---|---|
| Fokus utama | Compose, simulator, bridge, Spark, backfill, integrasi, demo | Laporan data quality dan hasil tantangan signature (HI/RUL), analisis di `laporan.md` | `laporan.md` (arsitektur, skema pesan, star schema, pernyataan AI), slide, penyuntingan video |
| Jatah kode (folder) | `src/simulator`, `src/bridge`, `src/spark`, `docker-compose.yml` | `src/etl`, `src/dags`, `src/consumer`: fungsi data quality dan hitungan HI/RUL, diuji dengan data contoh | `src/sql`, `src/dashboard`, `config/scenario.yaml`: DDL star schema dan master data, panel Grafana |
| Syarat | Data contoh sudah ada di `data/sample/` | Data contoh dan log kebenaran | Data contoh, akses Grafana |

Tugas bersama: uji `docker compose up` di mesin selain Mac mini (reprodusibilitas), refleksi `refleksi/NIM_Nama.md` masing-masing.

Dokumen perencanaan lengkap (45 tugas dan urutannya) ada di dokumen To-Do dan spreadsheet tracker kelompok.
