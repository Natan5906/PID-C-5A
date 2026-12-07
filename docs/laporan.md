# Laporan Implementasi Topik 5A — Pemantauan Rak Server

> **Status dokumen:** laporan teknis berbasis bukti yang tersedia pada
> 7 Desember 2026. Ini belum membuktikan seluruh deliverable kelompok selesai:
> proposal W1, uji pada komputer target Windows/Docker Desktop 8 GB, video W6,
> refleksi individual, dan persetujuan kontribusi/penggunaan AI masih perlu
> dilengkapi sebelum pengumpulan final.

## Identitas

- **Kelompok:** 1 (PID-001)
- **Kelas:** C
- **Topik:** 5A — Rak Server
- **Anggota:**
  1. Reinhad MP Simamora — 245150300111004
  2. Natanael Steve Irwanto — 245150300111033
  3. Decsa Putra Limansantoso — 245150300111048
- **Repository kerja:** `repo-kelompok`
- **Branch yang diperiksa:** `feat/integrasi-tiket-05-07`
- **Commit HEAD saat laporan disusun:** `6e50afd`
- **Status perubahan:** worktree memiliki perubahan lokal yang belum di-commit.
  Hasil runtime dan laporan ini merujuk pada worktree tersebut, bukan commit
  bersih yang dapat direproduksi hanya dengan checkout `6e50afd`.
- **Tanggal bukti runtime terbaru yang dirujuk:** 2026-12-07 (UTC)

## Ringkasan

Proyek ini mengintegrasikan simulator telemetri pusat data dengan pipeline
MQTT, Kafka, Spark, MongoDB, Airflow, MySQL master data, MySQL warehouse, dan
dashboard Flask. Compose stack berjalan bersama pada Docker Engine workspace.
Uji runtime menunjukkan output Spark untuk agregat 1/5 menit, alert hotspot,
dan PUE tersedia di Kafka serta dapat ditampilkan dashboard LIVE. ETL manual
untuk rentang tujuh hari berhasil pada run
`manual__demo_chunked_20261207`; hasil kualitas data tersimpan di MongoDB dan
fakta warehouse ditampilkan pada dashboard.

Validasi otomatis yang tercatat: **57 tes pipeline** dan **18 tes dashboard**
lulus; `docker compose config -q` lulus; endpoint dashboard `/healthz`
mengembalikan `ok`. Bukti ini berasal dari Docker Engine workspace, bukan
Windows/Docker Desktop target 8 GB.

Hasil yang memerlukan tindak lanjut:

- Pada quality report, jumlah `captured` untuk counter reset dan satuan suhu
  sedikit lebih tinggi daripada jumlah `inserted`; angka tersebut perlu
  direkonsiliasi sebelum dianggap sebagai tingkat deteksi yang akurat.
- Dari 2.508 heartbeat hilang yang dilaporkan disisipkan, 52 tercatat tertangkap
  pada report yang ditampilkan. Hasil ini memerlukan investigasi kualitas ETL.
- Ringkasan warehouse yang terlihat mencatat nol hotspot, meskipun topic Kafka
  memiliki event hotspot. Sumber, rentang waktu, dan kelengkapan pemuatan fakta
  perlu dicocokkan.
- Riwayat CPU/suhu/daya di warehouse belum tersedia. Tren PUE harian tersedia.
- DAG Airflow sedang paused; run manual berhasil, tetapi satu scheduled run
  pada 2026-12-07 tercatat gagal.
- Draft deck presentasi telah disiapkan di
  [presentasi-topik-5a.pptx](./presentasi-topik-5a.pptx), tetapi perlu ditinjau
  dan disetujui kelompok. Video demo, proposal W1, refleksi setiap anggota,
  dan validasi Windows 8 GB belum tersedia sebagai bukti final.

## 1. Tujuan dan ruang lingkup

Tujuan implementasi adalah menunjukkan pemantauan rack server menggunakan
telemetri perangkat, deteksi kondisi operasional, pengukuran PUE, penyimpanan
historis, dan dashboard. Simulator menyediakan 22 perangkat: 16 server, 4 PDU,
dan 2 CRAC. Data kotor yang dapat disisipkan mencakup counter reset, satuan
suhu Fahrenheit yang tidak konsisten, dan heartbeat hilang.

Ruang lingkup yang benar-benar tersedia di worktree:

- Telemetri simulator mengalir melalui MQTT dan bridge ke Kafka.
- Consumer menyimpan telemetri mentah dan laporan injeksi di MongoDB.
- Spark menghasilkan agregat per rak, alert hotspot/heartbeat, dan PUE.
- Airflow menjalankan ETL tujuh hari dengan Pandas, laporan kualitas, dan load
  ke warehouse MySQL.
- Warehouse menyediakan star schema untuk fakta alert dan PUE.
- Dashboard Flask memiliki mode LIVE dan DEMO. Mode LIVE tidak mengganti data
  kosong atau gagal dengan fixture sintetis.

Di luar bukti lengkap saat ini: reproduksi pada komputer Windows/Docker Desktop
RAM 8 GB; pemulihan Spark setelah restart; jaminan exactly-once dan kebijakan
late data; histori warehouse untuk korelasi CPU/suhu/daya; serta paket
penyerahan W1/W6 lengkap.

## 2. Arsitektur dan jalur data

```text
Simulator (22 perangkat)
  -> MQTT
  -> Bridge
  -> Kafka datacenter.telemetry
       -> MongoDB raw storage (telemetry dan injection reports)
       -> Spark streaming
            -> datacenter.rack.aggregate
            -> datacenter.alert
            -> datacenter.pue
            -> Dashboard Flask LIVE

MongoDB raw + injection reports + MySQL master data
  -> Airflow DAG pid_telemetry_etl / Pandas ETL
  -> MySQL warehouse (star schema)
  -> Dashboard quality report, ringkasan alert 7 hari, dan tren PUE harian
```

Komponen Compose mencakup `mqtt`, `kafka`, `mongodb`, `mysql`, `warehouse`,
`raw-storage`, `bridge`, `simulator`, `spark`, `master-init`, `airflow`, dan
`dashboard`. `master-init` adalah job sekali jalan; status `Exited (0)` setelah
seed selesai merupakan hasil yang diharapkan.

### Kontrak dan aliran data

Pesan telemetri mempertahankan field utama `device_id`, `device_type`,
`timestamp`, `rack_id`, dan `data`. Simulator menambahkan `run_id` serta
`cycle_number` untuk idempotensi backfill. Bridge menambahkan `ingestion_time`
dan quality flags.

Topic dan penyimpanan yang dipakai:

| Aliran | Tujuan |
|---|---|
| MQTT `pid/datacenter/telemetry` | Telemetri perangkat |
| MQTT `pid/datacenter/injection-report` | Jumlah pesan dan injeksi per siklus |
| Kafka `datacenter.telemetry` | Raw telemetry untuk downstream |
| Kafka `datacenter.injection_report` | Laporan injeksi |
| MongoDB `telemetry_raw` / `injection_reports` | Dokumen raw dan laporan; database lokal dipisahkan lewat konfigurasi `.env` |
| Kafka `datacenter.rack.aggregate` | Agregat 1 dan 5 menit per rak |
| Kafka `datacenter.alert` | Event hotspot dan heartbeat dengan status active/recovered |
| Kafka `datacenter.pue` | Nilai PUE terbaru untuk period hour/day |

### Definisi metrik

- Agregat Spark memakai window event-time UTC 1 dan 5 menit. Snapshot kumulatif
  diterbitkan ketika microbatch memperbarui window.
- Hotspot memakai rata-rata inlet lima menit di atas 27 °C, atau aturan delta
  outlet-inlet relatif terhadap rak lain. Perubahan status menghasilkan event
  `active` atau `recovered`.
- Heartbeat menjadi overdue setelah lebih dari 120 detik tanpa pesan; waktu
  diproses memakai process/receive time UTC.
- Daya IT dan pendinginan dihitung dari rata-rata daya per perangkat PDU/CRAC
  dalam bucket, lalu dijumlahkan. PUE adalah
  `(daya IT + daya pendinginan) / daya IT`. Angka merupakan rata-rata daya
  terukur, bukan integral energi.
- Dashboard memisahkan hotspot aktif dari daftar event hotspot 24 jam. Consumer
  alert/PUE membaca ulang topic saat provider dimulai, sedangkan consumer
  agregat dimulai dari data terbaru. Histori telemetri dashboard tetap kosong
  karena schema/query histori CPU/suhu/daya belum tersedia di warehouse.

Detail kontrak dan batas implementasi tercatat di
[integrasi-decsapipeline.md](./integrasi-decsapipeline.md) dan
[dashboard-integration.md](./dashboard-integration.md).

## 3. Implementasi dan pemilik

| Komponen | Implementasi/lokasi | Bukti atribusi yang tersedia |
|---|---|---|
| Foundation dan Compose | `docker-compose.yml`, `.env.example`, `README.md` | Commit lokal Reinhad mencakup foundation dan validasi Compose. |
| Simulator | `src/simulator.py`, `src/config/simulator.example.yaml` | Paket simulator Decsa diintegrasikan; dokumentasi mencatat attribution dan perubahan salinan lokal. |
| MQTT/Kafka bridge | `src/bridge.py` | Implementasi bridge Decsa tercatat pada dokumentasi integrasi; runtime service berjalan. |
| Spark rules/streaming | `src/spark_rules.py`, `src/spark_streaming.py`, `src/streaming_processor.py` | Rules/pipeline Decsa dengan reducer stateful dan tes integrasi; attribution dirinci dalam dokumentasi. |
| MongoDB/master data | `src/raw_storage.py`, `src/master_data.py` | Consumer raw dan job seed master berjalan di Compose. |
| Airflow/ETL | `src/dags/telemetry_etl.py`, `src/etl.py` | Run manual sukses; detail run dan keterbatasan dijelaskan di bagian pengujian. |
| Warehouse | `src/warehouse.py` | Tiga dimensi (`dim_time`, `dim_rack`, `dim_device`) dan dua fakta (`fact_pue`, `fact_alert`). |
| Dashboard | `src/dashboard/` | Flask LIVE/DEMO, Kafka snapshot provider, MongoDB quality report, dan query warehouse. |

Git history lokal yang diperiksa menunjukkan sejumlah commit Reinhad untuk
foundation, dashboard, dan integrasi. Commit `39a4860` oleh `Natan5906`
menambahkan spesifikasi Topik 5A dan tiket kelompok. Paket simulator/bridge/
Spark diatribusikan kepada Decsa pada
[dokumentasi integrasi](./integrasi-decsapipeline.md), tetapi commit lokal
khusus Decsa tidak terlihat pada riwayat yang diperiksa. Pembagian peran dan
kontribusi akhir harus dikonfirmasi oleh masing-masing anggota; tabel ini bukan
pengganti refleksi individual.

## 4. Setup dan pengoperasian

### Prasyarat

- Docker Engine dan Docker Compose v2.
- Untuk target tugas: Windows/Docker Desktop dengan RAM 8 GB; target ini belum
  diuji dari environment workspace.
- `.env` lokal dengan credential development yang unik. Jangan memasukkan
  credential ke laporan, screenshot, atau Git.

### Menyalakan stack

Jalankan dari root repository:

```bash
docker compose config -q
docker compose up -d --build
docker compose ps
curl -fsS http://localhost:8501/healthz
```

Untuk menyiapkan backfill tujuh hari dan ETL secara berurutan pada Linux,
macOS, atau WSL:

```bash
sh scripts/demo.sh
```

Skrip menunggu service, menyiapkan master data, mengirim satu sampel per
perangkat per menit untuk backfill, menunggu data masuk MongoDB, memicu DAG ETL,
dan menunggu hasilnya. Dashboard dibuka di `http://localhost:8501`. Pada
PowerShell native, gunakan langkah Compose README dan jalankan skrip `.sh`
melalui WSL jika diperlukan.

Untuk menghentikan service tanpa menghapus named volumes:

```bash
docker compose stop
```

Jangan gunakan `docker compose down -v` untuk demonstrasi atau troubleshooting
karena perintah tersebut menghapus volume.

### Reproduksibilitas dan konfigurasi

Backfill memakai identitas `run_id`/`cycle_number` agar pengulangan melakukan
upsert. ETL memproses staging dalam batch 1.000 baris dan commit per batch
untuk mengurangi transaksi besar. Database MongoDB lokal disetel terpisah dari
database sebelumnya melalui `.env` yang diabaikan Git; nilainya tidak
dimasukkan ke laporan.

## 5. Pengujian dan hasil runtime

### Pengujian otomatis

| Suite | Hasil | Cakupan utama |
|---|---:|---|
| Tes pipeline | **57 passed** | ETL, master data, raw storage, warehouse, simulator/bridge/rules dan pipeline-related logic. |
| Tes dashboard | **18 passed** | Mapping LIVE Kafka, active/recovered hotspot 24 jam, replay alert/PUE, PUE LIVE, empty/null states, dan no-demo-fallback. |
| Tes reducer streaming | **5 passed** | Akumulasi window lintas batch, hotspot/recovery, heartbeat saat batch kosong, dan PUE jam/hari. Termasuk dalam suite pipeline, bukan tambahan di luar 57. |
| `docker compose config -q` | **Lulus** | Compose dapat dirender dari konfigurasi lokal. |
| Dashboard `/healthz` | **HTTP 200 (`ok`)** | Endpoint health dashboard. |
| `git diff --check` | **Lulus** | Pemeriksaan whitespace pada perubahan saat diuji. |

`pytest` untuk suite pipeline dipasang hanya di container validasi disposable
karena image pipeline aplikasi tidak menyertakannya. Tidak ada dependency
project yang diubah hanya untuk menjalankan validasi itu.

### Runtime Compose dan Airflow

Pemeriksaan pada 2026-12-07 sekitar 12:59 UTC menunjukkan service berikut
berjalan: Airflow, bridge, dashboard, Kafka, MongoDB, MQTT, MySQL master,
raw-storage, simulator, Spark, dan warehouse. Healthcheck Airflow, dashboard,
Kafka, MongoDB, MQTT, MySQL, dan warehouse lulus; bridge, raw-storage,
simulator, dan Spark berjalan tanpa healthcheck terpisah. `master-init` telah
selesai dengan exit code 0.

Run Airflow:

| Run | Status | Catatan |
|---|---|---|
| `manual__demo_chunked_20261207` | **success** | ETL manual tujuh hari; quality report yang dibaca dashboard memiliki window 2026-11-30 01:11:25 sampai 2026-12-07 01:11:25 UTC. |
| `scheduled__2026-12-07T00:00:00+00:00` | **failed** | Terlihat di daftar Airflow saat laporan disusun; sebabnya tidak dinyatakan tanpa pemeriksaan task log. |

DAG sedang paused setelah run manual. Karena itu laporan tidak mengklaim bahwa
penjadwalan hourly saat ini berjalan sukses terus-menerus.

### Output streaming dan dashboard LIVE

Pemeriksaan Kafka pada 2026-12-07 menunjukkan:

- `datacenter.rack.aggregate` berisi record untuk window 1 dan 5 menit.
- `datacenter.alert` memiliki event hotspot `active` dan `recovered`.
- `datacenter.pue` memiliki record period hour dan day.
- Dashboard yang dibangun ulang dan dimulai ulang menerima output Kafka,
  menampilkan `MODE LIVE`, nilai PUE, event hotspot 24 jam, quality report, dan
  ringkasan/tren warehouse. `/healthz` merespons `ok`.

Snapshot LIVE lain yang diperiksa pada 2026-12-07 12:59 UTC menampilkan PUE
hour/day masing-masing **3.90**. Snapshot harian warehouse yang tersedia
meliputi 2026-12-01 hingga 2026-12-06. Nilai ini adalah hasil pada saat
pemeriksaan, bukan konstanta sistem.

### Data quality dan warehouse yang tampak pada dashboard

Quality report `pid_telemetry_etl:manual__demo_chunked_20261207` menampilkan:

| Jenis | Inserted | Captured | Catatan |
|---|---:|---:|---|
| Counter reset | 1.806 | 1.808 | Captured lebih tinggi 2 dari inserted; perlu direkonsiliasi. |
| Satuan suhu tidak konsisten | 3.597 | 3.640 | Captured lebih tinggi 43 dari inserted; perlu direkonsiliasi. |
| Heartbeat hilang | 2.508 | 52 | Sekitar 2,1% dari jumlah inserted tercatat captured pada report ini. |

Ringkasan warehouse tujuh hari yang terlihat:

| Rak | Total alert | Hotspot | Heartbeat |
|---|---:|---:|---:|
| RACK-01 | 8 | 0 | 8 |
| RACK-04 | 7 | 0 | 7 |
| RACK-02 | 5 | 0 | 5 |
| RACK-03 | 3 | 0 | 3 |

Tren PUE harian yang ditampilkan:

| Tanggal UTC | PUE | Daya fasilitas (kW) |
|---|---:|---:|
| 2026-12-01 | 3,91 | 53,74 |
| 2026-12-02 | 3,92 | 53,77 |
| 2026-12-03 | 3,92 | 53,79 |
| 2026-12-04 | 3,92 | 53,80 |
| 2026-12-05 | 3,92 | 53,78 |
| 2026-12-06 | 3,89 | 53,41 |

## 6. Temuan berbasis data

Temuan berikut diturunkan dari quality report dan tampilan warehouse aktual
yang diperiksa pada 2026-12-07. Interpretasi dibatasi pada window dan angka
yang terlihat; validasi dengan pemilik data tetap diperlukan.

### Temuan 1 — Jumlah captured tidak konsisten dengan inserted

- **Rentang:** quality report ETL 2026-11-30 01:11:25 sampai 2026-12-07
  01:11:25 UTC.
- **Metode:** membaca pasangan `inserted`/`captured` dari quality report di
  MongoDB yang ditampilkan dashboard.
- **Hasil:** counter reset 1.806/1.808; satuan suhu 3.597/3.640; heartbeat
  hilang 2.508/52.
- **Interpretasi:** dua kategori pertama memiliki `captured` lebih besar
  daripada `inserted`, sementara heartbeat hilang jauh lebih rendah. Angka ini
  belum mendukung klaim akurasi deteksi 100%; definisi hitungan, duplikasi,
  pencocokan laporan, dan filter window perlu diaudit.
- **Batasan:** laporan kualitas yang tersedia hanya satu run manual yang
  ditampilkan; penyebab ketidaksesuaian belum dibuktikan.

### Temuan 2 — Fakta alert warehouse didominasi heartbeat

- **Rentang:** query ringkasan alert warehouse tujuh hari yang ditampilkan pada
  dashboard.
- **Metode:** query per rak berdasarkan jumlah alert, hotspot, dan heartbeat.
- **Hasil:** RACK-01 memiliki 8 alert (8 heartbeat, 0 hotspot); RACK-04 7;
  RACK-02 5; RACK-03 3. Total yang tampak 23 alert, semuanya heartbeat.
- **Interpretasi:** pada query dan window tersebut, RACK-01 paling bermasalah
  menurut total alert.
- **Batasan:** Kafka juga memiliki event hotspot, tetapi fakta warehouse yang
  terlihat menghitung nol hotspot. Perbedaan sumber/rentang waktu dan proses
  load harus dicocokkan sebelum menyimpulkan bahwa hotspot tidak terjadi dalam
  histori.

### Temuan 3 — PUE harian relatif stabil di sekitar 3,9

- **Rentang:** 2026-12-01 sampai 2026-12-06 pada fakta warehouse.
- **Metode:** membaca tren PUE harian dan daya fasilitas dari dashboard LIVE.
- **Hasil:** PUE berada pada rentang 3,89–3,92; daya fasilitas 53,41–53,80 kW.
  Snapshot Kafka saat pemeriksaan lain menampilkan PUE hour/day 3,90.
- **Interpretasi:** menurut definisi implementasi, daya fasilitas yang
  dimodelkan sekitar 3,9 kali daya IT pada periode ini. Ini dapat menjadi
  baseline untuk diperiksa terhadap tujuan efisiensi pendinginan.
- **Batasan:** implementasi memakai rata-rata daya sensor, bukan integrasi
  energi; kelengkapan sampling perangkat dan definisi lapangan belum
  divalidasi. Nilai tidak boleh dibandingkan langsung dengan metrik fasilitas
  lain tanpa memastikan definisinya sama.

## 7. Dashboard dan demo

Mode LIVE saat diperiksa menampilkan:

- PUE terbaru per jam dan per hari dari topic Kafka Spark.
- Agregat per rak 1 menit dan 5 menit.
- Hotspot aktif, serta event hotspot `active`/`recovered` dalam 24 jam.
- Laporan kualitas ETL dari MongoDB.
- Ringkasan alert warehouse tujuh hari dan tren PUE harian.
- Empty state untuk histori telemetri CPU/suhu/daya karena tabel/query
  warehouse tersebut belum tersedia.

Mode DEMO tetap ada untuk uji UI terisolasi dan berisi data sintetis. Data
DEMO diberi label tersendiri dan tidak dipakai sebagai fallback LIVE.

### Panduan adegan video

Rencana video maksimal 4 menit 50 detik tersedia di
[skenario-video-demo.md](./skenario-video-demo.md). Saat rekaman:

1. Tampilkan diagram alur dan `docker compose ps`, tanpa menampilkan `.env`.
2. Tunjukkan output Kafka dan dashboard LIVE; jelaskan hotspot aktif terpisah
   dari event yang sudah pulih.
3. Tampilkan run ETL manual, quality report, warehouse, dan tiga temuan di
   atas dengan window waktu yang disebutkan.
4. Nyatakan bahwa DAG sedang paused, uji target Windows 8 GB belum selesai,
   dan histori telemetri CPU/suhu/daya belum ada.
5. Kontribusi serta refleksi disampaikan/dikonfirmasi oleh masing-masing
   anggota. Jangan menyebut video telah selesai sebelum file rekaman tersedia.

## 8. Batasan dan risiko

1. **Target perangkat belum diverifikasi.** Full stack berjalan pada Docker
   Engine workspace yang dilaporkan memiliki sekitar 3,65 GiB memori dan 12
   CPU. Ini bukan uji pada Windows/Docker Desktop RAM 8 GB.
2. **Scheduled ETL belum stabil.** Manual ETL berhasil, tetapi scheduled run
   pada 2026-12-07 00:00 gagal dan DAG kini paused. Periksa task log sebelum
   mengaktifkan jadwal.
3. **Data quality perlu audit.** `captured` melebihi `inserted` pada dua
   kategori, dan heartbeat memiliki selisih besar.
4. **Warehouse hotspot tidak cocok dengan topic event.** Data sumber, ETL,
   jendela waktu, dan pemetaan `alert_type` perlu ditelusuri.
5. **Tidak ada histori telemetri warehouse** untuk grafik korelasi CPU, suhu,
   dan daya. Dashboard menampilkan tren PUE harian, bukan korelasi telemetri
   historis.
6. **Spark berjalan dengan state di memori proses.** Checkpoint/recovery setelah
   restart, exactly-once, dan aturan watermark/late data belum dibuktikan.
7. **Heartbeat terkontrol belum dibuktikan end-to-end** pada broker dengan
   perangkat yang sengaja diam selama lebih dari dua menit; reducer memiliki
   tes unit untuk timeout/recovery.
8. **Deliverable kelompok belum lengkap.** Proposal W1, rekaman video W6,
   slide final, refleksi individual, dan persetujuan pernyataan penggunaan AI
   belum diverifikasi sebagai artefak final.

## 9. Kontribusi individu dan penggunaan AI

### Bukti kontribusi yang tersedia

| Anggota | Bukti yang dapat dirujuk | Yang masih harus dikonfirmasi |
|---|---|---|
| Reinhad MP Simamora | Riwayat Git lokal memuat commit foundation, dashboard Flask, integrasi Kafka/dashboard, perbaikan streaming, dan dokumentasi/validasi. | Setiap anggota perlu meninjau daftar file/commit akhir dan menyetujui deskripsi kontribusi untuk pengumpulan. |
| Natanael Steve Irwanto | Riwayat lokal menunjukkan commit `39a4860` oleh `Natan5906` untuk spesifikasi Topik 5A dan tiket kelompok. | Komponen implementasi lain atau kontribusi lanjutan belum terverifikasi dalam riwayat lokal yang diperiksa; minta anggota mengonfirmasi bukti/commit. |
| Decsa Putra Limansantoso | Simulator, bridge, Spark rules, dan entry point streaming diatribusikan sebagai paket Decsa dalam dokumentasi integrasi. | Commit lokal khusus Decsa tidak tampak pada `git log` yang diperiksa; minta anggota mengonfirmasi commit atau bukti asal/kontribusinya. |

Ringkasan kontribusi dan pembelajaran berdasarkan pembagian tiket tersedia di
[refleksi/](../refleksi/): Decsa 01–03, Natanael 04–06, dan Reinhad 07–09.
Dokumen tersebut merangkum cakupan tugas dan status proyek, bukan pernyataan
pengalaman pribadi anggota.

### Pernyataan penggunaan AI

AI digunakan sebagai alat bantu pada iterasi integrasi ini untuk coding,
debugging, pengujian, dan penyusunan dokumentasi. Perubahan dan klaim teknis
dalam laporan dibandingkan dengan kode, tes, log, atau output runtime yang
tersedia; penggunaan AI tidak menggantikan pemeriksaan dan tanggung jawab
anggota kelompok. Pernyataan ini hanya menjelaskan bantuan AI pada pekerjaan
integrasi yang tercatat di sini. Kelompok harus menyetujui redaksi akhir dan
menambahkan penggunaan AI anggota lain jika ada.

## 10. Status milestone dan penyelesaian

| Milestone/area | Status berdasarkan bukti saat ini |
|---|---|
| W1 proposal, arsitektur, skema, pembagian peran dan varian | Belum diverifikasi; proposal final tidak ditemukan pada artefak yang diperiksa. |
| W3 MQTT, Spark windowed, raw MongoDB | Bukti runtime tersedia untuk publish MQTT/Kafka, output Spark, dan raw storage; gunakan dokumen verifikasi sebagai artefak. |
| W5 Airflow, warehouse, dashboard dan signature | Manual ETL sukses; fakta warehouse dan dashboard LIVE tersedia. Scheduled run tidak dinyatakan stabil. |
| W6 laporan, slide, video maksimal 5 menit, refleksi | Laporan teknis dan draft deck presentasi tersedia; deck perlu persetujuan kelompok, sedangkan video dan refleksi anggota belum diverifikasi. |
| Target Windows/Docker Desktop 8 GB | Belum diuji; jalankan checklist di bagian target Windows pada [verifikasi-dashboard.md](./verifikasi-dashboard.md). |
| Tiket 09 | Tetap terbuka sampai bukti W1/W6, kontribusi/komitmen anggota dan validasi target dilengkapi. |

## Lampiran dan sumber bukti

- [README proyek dan instruksi menjalankan stack](../README.md)
- [Draft deck presentasi Topik 5A](./presentasi-topik-5a.pptx)
- [Verifikasi runtime dashboard, Compose, tes, dan keterbatasan](./verifikasi-dashboard.md)
- [Kontrak integrasi dashboard](./dashboard-integration.md)
- [Integrasi Decsa, kontrak Kafka/Spark, dan semantik PUE](./integrasi-decsapipeline.md)
- [Kerangka slide demo](./outline-slide-demo.md)
- [Skenario video demo](./skenario-video-demo.md)
- [Draf refleksi anggota](../refleksi/)
- [Tiket 01–09 dan progress](../.scratch/pid-topic-5a/issues/)

**Kesimpulan:** stack lokal, jalur LIVE hotspot/PUE, dashboard, dan run manual
ETL telah memiliki bukti implementasi dan validasi. Hasil kualitas data
menunjukkan selisih yang perlu ditelusuri; scheduled ETL belum dapat diklaim
stabil. Laporan ini tidak menyatakan seluruh tugas kelompok selesai sampai
proposal, validasi Windows 8 GB, bukti video/slide, refleksi seluruh anggota,
dan pemeriksaan kontribusi akhir tersedia.
