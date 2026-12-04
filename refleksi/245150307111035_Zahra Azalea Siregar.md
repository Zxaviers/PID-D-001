# Refleksi Zahra Azalea Siregar

**NIM:** 245150307111035

Dalam tugas ini, saya mengerjakan bagian data quality dan analisis health index (HI) serta remaining useful life (RUL) untuk data sensor mesin CNC. Saya belajar bahwa data dari perangkat berbeda tidak selalu memiliki kolom yang sama, jadi nilai kosong belum tentu berarti datanya rusak. Saya juga menggunakan urutan kedatangan dan nomor `seq` untuk mengenali pesan terlambat, lalu membandingkan hasil deteksi dengan truth log.

Hal yang paling menarik adalah hasil deteksi `late` sangat dipengaruhi oleh jarak pengiriman data. Pada data dengan jeda 15 menit, banyak pesan yang terlambat 5–90 detik tetap datang sebelum pesan berikutnya, sehingga urutan `seq`-nya masih terlihat normal. Hanya 83 dari 596 pesan terlambat yang terdeteksi. Pada data dengan jeda 30 detik, 252 dari 329 pesan terlambat terdeteksi. Dari sini saya memahami bahwa data contoh tidak selalu bisa menunjukkan semua masalah yang mungkin terjadi pada sistem real-time.

Saya juga belajar bahwa nilai sensor rendah tidak selalu berarti mesin sehat. Saat mesin DOWN, getaran dan suhu bisa turun, sehingga rumus HI biasa justru memberi nilai tinggi. Karena itu, jam dengan DOWN minimal 30 menit diberi HI 0. Untuk RUL, jam ketika mesin banyak IDLE atau DOWN dikeluarkan dari regresi karena getaran saat mesin diam bisa membuat tren terlihat lebih baik dari kondisi sebenarnya. Pada CNC-02, setelah jam tersebut dikeluarkan, RUL menjadi 40,1 jam dan memicu alert.

Saya menggunakan Copilot SDK di VS Code untuk membantu memeriksa kode, tes, dan penjelasan hasil. Saya tetap perlu memahami keputusan desain dan memeriksa hasilnya, bukan hanya menerima keluaran alat. Tes otomatis dan menjalankan skrip pada kedua dataset membantu saya menemukan apakah hasil program sesuai dengan data contoh. Jika tugas ini dilanjutkan, saya ingin menguji lebih banyak kasus batas dan membandingkan deteksi berbasis `seq` dengan watermark pada aliran data real-time.
