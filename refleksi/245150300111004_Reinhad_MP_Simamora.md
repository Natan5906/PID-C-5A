# Refleksi Individu Proyek Akhir PID

## Identitas

- Nama: Reinhad MP Simamora
- NIM: 245150300111004
- Kelompok: 1 (PID-001)
- Kelas: C
- Topik: 5A — Pemantauan Rak Server
- Tanggung jawab: Foundation, Dashboard, Dokumentasi, dan Verifikasi

## Kontribusi dalam proyek

Dalam proyek ini, saya bertanggung jawab pada Tiket 01, Tiket 08, dan
Tiket 09. Cakupan pekerjaan saya meliputi struktur proyek, konfigurasi
Docker Compose, dashboard, serta dokumentasi dan verifikasi sistem.

Pada bagian foundation, saya menyiapkan dan menyesuaikan konfigurasi
layanan agar komponen kelompok dapat dijalankan dalam lingkungan Docker.
Saya juga menyiapkan contoh konfigurasi environment serta petunjuk
pengoperasian. Ketika menggabungkan hasil anggota lain, saya perlu
memperhatikan kesesuaian nama layanan, alamat koneksi, port, dan
dependensi antarkomponen.

Pada bagian dashboard, saya mengerjakan tampilan pemantauan rak server
dan integrasinya dengan keluaran Kafka. Dashboard menampilkan agregat
satu dan lima menit, informasi suhu, penggunaan CPU, daya, serta
informasi alert dan PUE yang tersedia dari pemrosesan streaming.
Saya membedakan mode demo yang menggunakan data contoh dengan mode
live yang membaca keluaran pipeline.

Pada bagian dokumentasi, saya menyusun petunjuk menjalankan proyek,
mencatat hasil pengujian dan kendala, serta membantu penyusunan laporan,
slide, dan bahan demonstrasi. Dalam pembagian presentasi, saya juga
menjelaskan konfigurasi perangkat simulator, penerimaan telemetry di
Kafka, dan record agregat hasil pengolahan Spark. Pembagian presentasi
tersebut tidak berarti seluruh kode ingestion dan streaming merupakan
hasil pekerjaan saya.

## Pembelajaran yang diperoleh

Saya memahami bahwa integrasi pipeline tidak cukup dilakukan dengan
menyalakan seluruh container. Setiap komponen harus menggunakan
kontrak data dan konfigurasi koneksi yang sesuai. Container yang
berjalan belum tentu berhasil menerima, mengolah, atau menyimpan data.

Saya juga belajar membedakan data telemetry mentah dengan hasil
agregasi. Telemetry berisi pengukuran masing-masing perangkat,
sedangkan agregat merangkum pengukuran berdasarkan rak dan jendela
waktu. Field seperti rack_id, window_minutes, window_start, dan
window_end membantu menjelaskan konteks hasil yang ditampilkan.

Pembelajaran lainnya adalah pentingnya membedakan waktu UTC dengan
WIB. Timestamp dengan akhiran Z menunjukkan UTC, sehingga waktu pada
record dapat terlihat berbeda tujuh jam dari waktu lokal. Selain itu,
hasil agregasi pada jendela yang belum selesai masih dapat berubah
ketika pesan baru diterima.

## Kendala dan cara mengatasinya

Kendala utama yang saya alami adalah keterbatasan RAM laptop sebesar
8 GB ketika menjalankan beberapa layanan sekaligus. Saya juga mengalami
kegagalan akses dashboard, konflik port 8501, dan error Docker Engine.
Kondisi tersebut membuat proses pengujian dan persiapan demonstrasi
perlu dilakukan secara bertahap.

Untuk menelusuri masalah, saya memeriksa status container, log layanan,
respons endpoint kesehatan dashboard, dan konfigurasi koneksi.
Saya belajar bahwa masalah akses localhost dapat berkaitan dengan
layanan yang berhenti, pemetaan port, atau lingkungan Dev Container.

Saya juga pernah menemui dashboard yang dapat dibuka tetapi belum
menampilkan data baru. Dari pengalaman tersebut, saya belajar
memeriksa aliran data secara terpisah, mulai dari telemetry yang masuk
ke Kafka hingga record agregat pada topic keluaran Spark.

## Pengujian yang saya amati

Dalam pengujian yang saya lakukan, saya membaca pesan telemetry dari
topic datacenter.telemetry dan record agregat dari topic
datacenter.rack.aggregate melalui terminal.

Record agregat yang ditampilkan memuat identitas rak, durasi jendela,
batas waktu, suhu inlet dan outlet, penggunaan CPU, serta daya.
Pemeriksaan ini memberikan bukti bahwa record tersedia pada topic
yang dibaca, tetapi tidak otomatis membuktikan seluruh komponen
pipeline telah memenuhi semua persyaratan.

Untuk penyimpanan raw, ETL, warehouse, dan data historis, saya perlu
mencocokkan dokumentasi dengan hasil pengujian anggota yang menangani
komponen tersebut. Saya berusaha membedakan hasil yang saya periksa
langsung dengan hasil yang dilaporkan oleh anggota lain.

## Kerja sama kelompok

Kelompok kami membagi pekerjaan berdasarkan komponen, kemudian
menggabungkan hasil implementasi. Saya menggunakan keluaran komponen
anggota lain sebagai sumber data dashboard dan berkoordinasi mengenai
kebutuhan integrasi.

Pengalaman ini menunjukkan bahwa penggabungan di akhir membutuhkan
ketelitian karena setiap anggota dapat memiliki konfigurasi dan versi
kode yang berbeda. Pada proyek berikutnya, saya ingin menyepakati
kontrak data lebih awal dan melakukan integrasi secara berkala agar
masalah tidak menumpuk menjelang demonstrasi.

## Penggunaan AI

Saya menggunakan ChatGPT dan agent AI pada lingkungan pengembangan
untuk membantu memahami kebutuhan tugas, menyusun konfigurasi dan
kode, menelusuri error, serta menyiapkan dokumentasi dan naskah
presentasi. AI juga membantu menyusun draf refleksi ini, yang saya
tinjau dan sesuaikan dengan pengalaman saya.

Bantuan AI tidak saya anggap sebagai bukti bahwa implementasi sudah
benar. Hasilnya tetap perlu diperiksa terhadap kode, konfigurasi,
dan keluaran pengujian. Saya bertanggung jawab untuk memahami serta
menjelaskan bagian yang menjadi tugas saya.

## Evaluasi diri dan rencana perbaikan

Saya masih perlu meningkatkan pemahaman tentang pengelolaan resource
Docker, pemulihan layanan, dan pengujian integrasi. Saya juga perlu
lebih disiplin mencatat hasil pengujian serta melakukan commit sejak
awal agar perkembangan pekerjaan dan kontribusi lebih mudah ditelusuri.

Pada proyek berikutnya, saya akan melakukan integrasi lebih dini,
menyimpan bukti pengujian per komponen, dan memastikan setiap langkah
dalam README dapat dijalankan ulang. Saya juga akan memeriksa
kesesuaian antara klaim dalam laporan dan bukti aktual sebelum
menyatakan suatu fitur selesai.