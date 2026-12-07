# Ringkasan Kontribusi dan Pembelajaran — Decsa Putra Limansantoso

## Cakupan tugas

Tiket 01–03 mencakup foundation dan Docker Compose, simulator telemetri, serta
ingestion MQTT ke Kafka.

## Ringkasan

Ruang lingkup ini membentuk jalur awal data: Compose menyiapkan layanan,
simulator menghasilkan telemetri untuk 16 server, 4 PDU, dan 2 CRAC, lalu
pesan diteruskan melalui MQTT dan bridge ke Kafka. Validasi proyek menunjukkan
konfigurasi Compose dapat dirender dan stack berjalan bersama pada Docker
Engine workspace. Pengujian pada Windows/Docker Desktop dengan RAM 8 GB masih
belum dilakukan.

Pembelajaran utama dari tiket-tiket ini adalah bahwa simulator, schema pesan,
topic, dan konfigurasi antarlayanan perlu selaras sejak awal. Lulusnya
pemeriksaan konfigurasi belum membuktikan seluruh alur berjalan pada perangkat
target; verifikasi end-to-end dan uji resource tetap diperlukan.
