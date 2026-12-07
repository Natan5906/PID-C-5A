# Ringkasan Kontribusi dan Pembelajaran — Natanael Steve Irwanto

## Cakupan tugas

Tiket 04–06 mencakup Spark streaming, raw storage dan master data, serta
Airflow ETL dan data quality.

## Ringkasan

Ruang lingkup ini menghubungkan hasil stream dengan penyimpanan dan pemrosesan
historis. Bukti proyek menunjukkan Spark menghasilkan agregat 1 dan 5 menit,
alert hotspot/heartbeat, serta PUE per jam dan per hari. Telemetri mentah dan
laporan injeksi disimpan di MongoDB, sedangkan master data menggunakan MySQL.
Run ETL manual tujuh hari berhasil.

Hasil ETL masih memerlukan tindak lanjut: `captured` lebih besar daripada
`inserted` untuk counter reset dan satuan suhu, sementara jumlah heartbeat
hilang yang tercatat tertangkap jauh lebih rendah. Scheduled run juga gagal
dan DAG sedang paused. Pembelajaran utama dari area ini adalah bahwa proses
yang sukses dijalankan belum menjamin kualitas hasil; window waktu,
perhitungan, dan jumlah data perlu direkonsiliasi sebelum jadwal diaktifkan
kembali.
