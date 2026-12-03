# Mulai di Sini (untuk Zahra dan Azzam)

Rizky menjalankan seluruh sistem di Mac mini. Kalian tidak butuh Mac mini. Kalian bekerja di laptop sendiri memakai
data contoh di folder `data/sample/`, di folder kode milik masing-masing, lalu commit dari akun GitHub sendiri.

Instruksi rinci per orang:
- Zahra: `docs/INSTRUKSI_ZAHRA.md`
- Azzam: `docs/INSTRUKSI_AZZAM.md`

## 1. Persiapan satu kali
1. Pasang Git dan Docker Desktop. Zahra juga pasang Python 3.10 atau lebih baru.
2. Terima undangan kolaborator GitHub dari Rizky (cek email atau halaman notifikasi GitHub), lalu terima.
3. Atur identitas Git dengan nama dan email akun GitHub kamu sendiri. Commit harus atas namamu, bukan nama orang lain:
   ```bash
   git config --global user.name "Nama Kamu"
   git config --global user.email "email-akun-github-kamu@contoh.com"
   ```
4. Ambil repo (URL diberikan Rizky):
   ```bash
   git clone <URL-REPO> PID-D-001
   cd PID-D-001
   ```

## 2. Aturan kerja
- Hanya ubah folder milikmu (lihat tabel di `docs/PEMBAGIAN_TUGAS.md`). Kalau perlu mengubah file milik orang lain, kabari pemiliknya.
- Sebelum mulai bekerja: `git pull`. Setelah selesai satu bagian: `git add <file>`, `git commit -m "pesan singkat"`, `git push`.
- Commit kecil dan sering (minimal sekali seminggu). Itu yang dinilai dosen sebagai bukti kontribusi.
- Jangan commit `.env`, kata sandi, volume database, atau folder `.venv`. Sudah ada di `.gitignore`.
- Kalau memakai AI untuk membantu (ChatGPT, Claude, Copilot, dan sebagainya), catat alat dan bagian yang dibantu, dan kirim ke Azzam untuk pernyataan AI di `laporan.md`. Kamu tetap harus bisa menjelaskan kode milikmu saat tanya jawab.
- Kalau macet lebih dari 30 menit, kabari Rizky di grup. Jangan menunggu sampai tenggat.

## 3. Data contoh yang tersedia
Semua dibuat oleh simulator, di `data/sample/`:
| Berkas | Isi |
|---|---|
| `week_900s.jsonl` | 7 hari penuh, 1 pesan per 15 menit per perangkat. Menampilkan CNC-01 rusak di hari ke-6 dan CNC-02 menuju kritis. |
| `last3h_30s.jsonl` | 3 jam terakhir dengan resolusi 30 detik (mendekati resolusi sebenarnya). |
| `week_900s_truth_log.jsonl` | Log kebenaran: daftar pesan kotor yang sengaja disisipkan, beserta jenisnya. |
| `week_900s_meta.json` | Ringkasan: jumlah pesan dan jumlah data kotor yang disisipkan per jenis. |

Satu baris pesan terlihat seperti ini:
```json
{"device_id":"CNC-01-VIB","device_type":"vibration","machine_id":"CNC-01","timestamp":"2026-12-02T10:00:00Z","seq":41,"data":{"vibration_rms_mms":3.1,"peak_g":1.09}}
```
Berkas disusun menurut urutan kedatangan, jadi pesan terlambat muncul tidak berurutan. Itu disengaja.

## 4. Bila data contoh kurang
Minta Rizky membuat ulang dengan parameter lain, atau jalankan sendiri (butuh Docker saja):
```bash
docker build -f src/simulator/Dockerfile -t pid-sim .
docker run --rm -v "$PWD/data:/app/data" pid-sim backfill --sink file --out data/out --end 2026-12-03T00:00:00Z
```
Windows PowerShell: ganti `$PWD` dengan `${PWD}`.
