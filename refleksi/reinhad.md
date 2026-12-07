# Ringkasan Kontribusi dan Pembelajaran — Reinhad MP Simamora

## Cakupan tugas

Tiket 07–09 mencakup warehouse star schema, integrasi dashboard real-time dan
historis, serta verifikasi final dan dokumentasi.

## Ringkasan

Ruang lingkup ini menyajikan fakta alert dan PUE dari warehouse serta output
streaming melalui dashboard. Dashboard LIVE menampilkan agregat per rak,
event hotspot aktif/pulih, PUE Spark, ringkasan alert tujuh hari, dan tren PUE
harian. Pengujian yang tercatat meliputi 18 tes dashboard dan 57 tes pipeline.

Verifikasi juga mengungkap batasan yang belum selesai: Kafka memiliki event
hotspot sementara ringkasan warehouse yang terlihat mencatat nol hotspot;
histori CPU, suhu, dan daya belum tersedia di warehouse; scheduled ETL tercatat
gagal; dan Windows/Docker Desktop 8 GB belum diuji. Pembelajaran utama dari
tiket-tiket ini adalah bahwa integrasi tampilan perlu didukung keterlacakan
sumber, rentang waktu, dan status validasi. Hasil tes atau tampilan LIVE saja
belum cukup untuk menyatakan seluruh milestone selesai.
