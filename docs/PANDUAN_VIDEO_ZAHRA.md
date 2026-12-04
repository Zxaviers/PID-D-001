# Panduan video demo untuk Zahra

Keputusan 4 Des: **Zahra merekam video demo sendiri** (menjalankan sistem di laptopnya, merekam layar, dan menarasikan).
Batas video: **5 menit**. Tenggat: 6 Des.

## 0. Syarat laptop
- Docker Desktop menyala. Alokasikan memori Docker **minimal 8 GB, idealnya 10 GB** (Docker Desktop, Settings, Resources; bila memakai WSL2, batasnya diatur di `%UserProfile%\.wslconfig` dengan `memory=10GB`, lalu jalankan `wsl --shutdown`).
- Tutup game, browser berat, dan aplikasi lain saat sistem berjalan. 15 layanan berjalan bersamaan.
- Internet saat pertama kali membangun image (unduhan beberapa GB, 10 sampai 20 menit).
- Ruang disk kosong minimal 15 GB.

## 1. Menjalankan sistem
```powershell
git clone https://github.com/Zxaviers/PID-D-001.git
cd PID-D-001
Copy-Item .env.example .env
docker compose up -d --build
```
Kalau MySQL atau PostgreSQL lokal di laptopmu sudah memakai port 3306 atau 5432, ubah di `.env`: `POSTGRES_PORT=15432` dan `MYSQL_PORT=13306`.

Tunggu sampai `docker compose ps -a` menunjukkan semua layanan `running` atau `healthy`. Layanan `backfill`, `kafka-init`, dan `airflow-init` boleh berstatus `Exited (0)`: memang selesai sekali jalan.
Backfill (data 7 hari) selesai dalam 1 sampai 3 menit setelah Mongo siap.

| Layanan | Alamat | Akun |
|---|---|---|
| Grafana | http://localhost:3000 | admin / admin |
| Airflow | http://localhost:8080 | admin / admin |

Dashboard: Grafana, menu Dashboards, **CNC Predictive Maintenance** (atau langsung `http://localhost:3000/d/cnc-overview`). Rentang waktu bawaannya 8 hari terakhir.

**Penting: skema gudang data (bagian Azzam).** Tabel `fact_machine_hourly` dan `fact_alert` dibuat dari `src/sql/01_star_schema.sql` buatan Azzam. Sebelum berkas itu ada di repo, panel historis (HI, RUL, alert, downtime) kosong dan DAG gagal di langkah pemuatan. Panel real-time tetap jalan.
Begitu Azzam sudah commit, jalankan dari awal supaya skema terpasang:
```powershell
git pull
docker compose down -v
docker compose up -d --build
```
`down -v` menghapus semua data lokal. Itu aman: data dibuat ulang oleh simulator.

## 2. Mengisi gudang data (wajib sebelum merekam)
1. Buka Airflow, DAG **cnc_pipeline**. Toggle-nya sudah aktif secara bawaan (kalau abu-abu, aktifkan).
2. Klik tombol putar (Trigger DAG). Empat tugas harus hijau berurutan: `extract_clean_load`, `dq_gate`, `predict_rul`, `build_alerts`. Biasanya 1 sampai 3 menit.
3. DAG juga berjalan sendiri tiap jam. Setelah sukses, refresh dashboard Grafana.
4. Pastikan sebelum merekam: panel HI per mesin berisi garis, panel RUL ada angka, tabel alert berisi baris.

Yang seharusnya terlihat (skenario data tetap, seed 42):
- CNC-01 menurun lalu **mati (DOWN)**: alert `maintenance_due` kemudian `machine_down`.
- CNC-02 menurun tapi masih hidup: RUL sekitar 40 sampai 48 jam, alert `maintenance_due`.
- CNC-03 banyak lonjakan sesaat tetapi sehat: **tidak ada alert** (RUL "stabil").
Angka persis bisa berbeda sedikit dari catatan ini karena waktu mulai simulasi berbeda. Rekam apa yang tampil, jangan menyebut angka dari catatan ini kalau layarmu berbeda.

## 3. Alur video (5 menit)
| Waktu | Isi | Yang ditunjukkan di layar |
|---|---|---|
| 0:00 sampai 0:30 | Pembuka: masalah (predictive maintenance mesin CNC) dan alur sistem | Diagram arsitektur di `README.md` atau slide |
| 0:30 sampai 1:30 | Data mengalir secara real-time | Terminal `docker compose ps -a` (semua jalan), lalu panel "Getaran real-time" dan "Alert real-time (Spark)" di Grafana |
| 1:30 sampai 2:15 | Orkestrasi | Airflow: grafik DAG empat tugas, status hijau |
| 2:15 sampai 3:15 | **Data quality (bagianmu)**: empat jenis data kotor dan hasil deteksinya | Panel "Kualitas data harian" di Grafana, dan tabel di `laporan.md` bagian 4 |
| 3:15 sampai 4:30 | **Health index dan RUL (bagianmu)**: HI turun, CNC-02 diperkirakan perlu perawatan, CNC-03 aman walau berlonjak | Panel "Health index per mesin", "Sisa umur (RUL)", dan "Alert historis (warehouse)" |
| 4:30 sampai 5:00 | Penutup: satu perintah `docker compose up` menjalankan semuanya, ringkasan | Layar penutup atau README |

Tips narasi:
- Tulis naskah lebih dulu, dibaca sambil melihat layar. Sekitar 130 kata per menit, jadi 5 menit kurang lebih 650 kata.
- Sebut angka dari layar (berapa persen data kotor, berapa jam RUL), bukan angka perkiraan.
- Satu kalimat alasan per keputusan penting (kenapa jam IDLE tidak ikut regresi, kenapa HI jam DOWN = 0).

## 4. Merekam
- Windows: tekan `Win + G` (Xbox Game Bar), atau pakai OBS Studio (gratis). Rekam layar 1080p, suara dari mikrofon laptop atau headset.
- Rekam per bagian (5 klip pendek) agar mudah mengulang, lalu gabungkan di editor (CapCut atau Clipchamp).
- Cek volume suara dan teks di layar terbaca (zoom browser 110 sampai 125 persen).
- Ekspor MP4. Simpan di luar repo; berkas video tidak di-commit. Kirim ke Rizky untuk dikumpulkan.

## 5. Kalau ada masalah
- Layanan restart terus atau Docker kehabisan memori: naikkan memori Docker, tutup aplikasi lain, `docker compose down` lalu `up -d` lagi.
- Panel kosong: cek DAG sudah sukses (bagian 2) dan rentang waktu Grafana masih 8 hari terakhir.
- Perintah gagal pada langkah pembangunan image: kabari Rizky dengan salinan pesan galatnya.
