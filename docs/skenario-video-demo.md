# Skenario Video Demo — Maksimal 5 Menit

> Rencana rekaman, bukan rekaman atau klaim kelulusan. Batas durasi total:
> **4 menit 50 detik**. Jangan merekam adegan integrasi sebagai sukses sampai
> ada output nyata dan dapat diulang.

| Waktu | Adegan / narasi | Sumber bukti dan catatan |
|---|---|---|
| 0:00–0:20 | Perkenalan topik, tim, dan tujuan pemantauan rak. | Pastikan nama/peran disetujui semua anggota. |
| 0:20–0:45 | Tunjukkan diagram jalur data yang benar-benar tersedia. Jelaskan batas komponen yang belum terintegrasi. | Tampilkan status aktual; jangan menggambar komponen pending seolah sudah berjalan. |
| 0:45–1:10 | Jalankan perintah reproducible dari README dan tunjukkan status service. | Rekam command, branch/commit, dan output aktual; jangan tampilkan `.env` atau credential. |
| 1:10–2:10 | Tunjukkan dashboard. Saat hanya mode demo tersedia, ucapkan “ini data sintetis MODE DEMO”, lalu tunjukkan agregat, hotspot, heartbeat, PUE, tren dan korelasi yang benar-benar terisi. | Browser pada image final; siapkan keadaan service sehat. Tidak mengklaim data live. |
| 2:10–3:10 | Setelah integrasi: tunjukkan pesan dari ingestion dan output Spark 1/5 menit/alert serta raw storage. | **Placeholder sampai W3 diuji.** Ganti dengan bukti log/record nyata; jika belum tersedia, nyatakan belum diuji dan jangan mengisi durasi dengan klaim. |
| 3:10–3:55 | Setelah integrasi: tunjukkan run DAG/ETL, tabel warehouse dan satu query yang mendasari grafik. | **Placeholder sampai W5 diuji.** Gunakan schema/query dan angka aktual yang disetujui. |
| 3:55–4:25 | Tunjukkan tes, startup ulang atau hasil repro dan tiga temuan berbasis data. | **Placeholder sampai tes/full pipeline dan analisis nyata selesai.** Tampilkan sumber data dan satuan. |
| 4:25–4:50 | Ringkasan, batasan yang masih ada, kontribusi per anggota dan penggunaan AI. | Kontribusi harus cocok dengan commit; pernyataan AI disetujui kelompok. |

## Checklist sebelum merekam

- [ ] Jalankan ulang demo dari langkah README pada commit final yang ditampilkan.
- [ ] Pastikan `.env`, password, token, dan data sensitif tidak terlihat.
- [ ] Periksa semua angka dan chart; tandai data sintetis secara eksplisit.
- [ ] Rekam adegan W3/W5 hanya jika bukti pipeline tersedia dan sesuai.
- [ ] Masukkan minimal tiga temuan hanya setelah analisis data aktual.
- [ ] Pastikan refleksi/kontribusi tiap anggota berasal dari anggota tersebut.
- [ ] Ukur durasi hasil edit; maksimum 5:00.
- [ ] Simpan tanggal, commit, environment, dan status keterbatasan.

Jika pipeline belum terintegrasi, rekaman yang ada hanya demonstrasi komponen
dashboard mode demo. Jangan menyebutnya sebagai demo end-to-end atau W6 lulus.
