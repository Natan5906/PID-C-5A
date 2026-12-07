# Integrasi Paket Decsa — Kontrak dan Verifikasi

## Asal kode dan batas salinan

Simulator, bridge, rules, dan pipeline Spark berasal dari paket Decsa yang
disediakan di `/workspaces/ai-driven-coding/PID-C-01/PID-C-5A`. Folder sumber
tersebut tidak diubah. Perbaikan di bawah hanya berlaku pada salinan
integrasi dalam `repo-kelompok`; kontribusi asal Decsa tetap dicatat.

| File salinan | Asal/fungsi |
|---|---|
| `src/simulator.py`, `src/config/simulator.example.yaml` | Kode Decsa dengan laporan injeksi MQTT dan mode backfill 1 sampel/perangkat/menit hingga 7 hari; mode live default tetap 22 perangkat per detik. |
| `src/bridge.py` | Meneruskan topic telemetri dan laporan injeksi ke topic Kafka terpisah serta menambah `ingestion_time`. |
| `src/raw_storage.py` | Consumer Kafka→MongoDB untuk telemetry mentah dan injection report; commit offset setelah write. |
| `src/master_data.py` | Schema/seed 4 rak, 22 perangkat, dan 3 threshold MySQL. |
| `src/etl.py` | ETL normalisasi, quality report inserted/captured, staging, dan load warehouse. |
| `src/warehouse.py` | Dimensi/fakta star schema, PUE per jam/hari, alert, dan query ringkasan 7 hari. |
| `src/dags/telemetry_etl.py` | Airflow DAG hourly dan callable ETL yang dapat dipicu manual oleh demo script. |
| `src/spark_rules.py` | Rules Decsa untuk hotspot, PUE, dan heartbeat; mendukung threshold master data. |
| `src/spark_streaming.py` | Entry point Decsa yang disesuaikan lokal untuk memproses batch Spark, tick heartbeat, dan menulis tiga topic output. |
| `src/streaming_processor.py` | Reducer stateful integrasi Reinhad; menampung agregasi event-time lintas microbatch. |
| `tests/test_streaming_processor.py` | Tes regresi integrasi Reinhad pada seam reducer stateful. |
| `tests/test_spark_rules.py` | Tes rules asal Decsa dengan tambahan kasus PUE saat daya IT nol. |

Dependency runtime pipeline dicatat pada `src/requirements-pipeline.txt`;
`src/pipeline.Dockerfile` menyediakan Java 17, PySpark 3.5.0, serta dependency
storage/ETL. Tidak ada perubahan pada paket sumber Decsa.

## Jalur dan output

- Simulator → MQTT topic `pid/datacenter/telemetry` dan
  `pid/datacenter/injection-report`.
- Bridge → Kafka raw topic `datacenter.telemetry` dan
  `datacenter.injection_report`.
- Mongo consumer → `pid_raw.telemetry_raw` dan
  `pid_raw.injection_reports`.
- Spark membaca raw Kafka dan mempublikasikan ke `datacenter.rack.aggregate`,
  `datacenter.alert`, serta `datacenter.pue` pada `kafka:29092`.
- Airflow DAG `pid_telemetry_etl` memproses Mongo raw + injection reports,
  master data MySQL, dan warehouse MySQL; quality report tersimpan di
  `pid_raw.quality_reports`.
- Dashboard mode LIVE menjadi default. Ia menggabungkan tiga output Kafka,
  quality report Mongo, query alert warehouse 7 hari, dan tren PUE harian.
  Grafik histori CPU/suhu/daya tetap kosong karena query historis metrik belum
  ada di warehouse; mode live tidak memakai fallback demo.

## Kontrak payload simulator dan ETL

Setiap record telemetri mempertahankan field dasar berikut:

```json
{
  "device_id": "SRV-R1-01",
  "device_type": "server",
  "timestamp": "2026-12-06T12:00:00Z",
  "rack_id": "RACK-01",
  "data": {
    "cpu_pct": 55.0,
    "inlet_temp_c": 21.3,
    "outlet_temp_c": 32.5,
    "unit": "C"
  }
}
```

Simulator menambahkan `run_id` dan `cycle_number` pada pesan yang diterbitkan.
Metadata tersebut dipakai sebagai identitas idempoten untuk backfill/live,
bukan pengganti lima field kontrak utama. Bridge menambah `ingestion_time` dan
`quality_flags` untuk telemetri. Laporan injeksi terpisah berbentuk:

```json
{
  "event_type": "injection_report",
  "report_id": "backfill-v1:0",
  "run_id": "backfill-v1",
  "cycle_number": 0,
  "simulated_at": "2026-11-29T12:00:00Z",
  "elapsed_seconds": 0,
  "published_messages": 22,
  "injected": {
    "counter_reset": 0,
    "fahrenheit": 0,
    "heartbeat_missing": 0
  }
}
```

Bridge menambah `ingestion_time` pada laporan. Raw telemetry di-upsert menurut
`(run_id, cycle_number, device_id)` dan injection report menurut `report_id`.
ETL mempertahankan metadata run pada staging agar dua run yang waktunya
tumpang-tindih dapat dicocokkan tanpa menggabungkan pesan dari perangkat yang
sama. Untuk payload lama tanpa metadata run, ETL tetap menolak rentang report
antar-run yang tumpang-tindih karena atribusinya tidak dapat dibuktikan.
Quality report berisi jumlah `inserted` dari laporan simulator dan jumlah
`captured` yang berhasil dideteksi ETL untuk reset counter, unit suhu, dan
heartbeat hilang. Staging warehouse di-upsert dalam batch 1.000 baris yang
dikomit satu per satu; jika run terhenti, ETL dapat mengulang upsert secara
idempoten tanpa menahan satu transaksi besar.

## Semantik output pada salinan repo-kelompok

### Agregat 1 dan 5 menit

- Reducer memakai tumbling event-time window UTC berdurasi 1 atau 5 menit.
  `window_start` inklusif dan `window_end` adalah batas akhir eksklusif.
- Akumulator dipertahankan lintas pemanggilan `process_batch` selama proses
  Spark hidup. Setiap microbatch yang menyentuh window mengirim snapshot
  kumulatif terbaru; `updated_at` menunjukkan timestamp event terbaru yang
  masuk ke snapshot.
- `inlet_avg_c`, `outlet_avg_c`, dan `cpu_avg_pct` adalah rata-rata sampel
  valid di rak dan window itu. Fahrenheit dikonversi ke Celsius sebelum
  dihitung. `inlet_max_c` adalah nilai maksimum pada window.
- `power_kw` adalah **rata-rata daya IT rak**: rata-rata sampel per perangkat
  PDU dalam window, lalu jumlah rata-rata antar-PDU pada rak. CRAC tidak
  dialokasikan ke daya rak karena simulator tidak memberikan aturan alokasi
  pendinginan per rak. Jika tidak ada sampel PDU, nilainya `null`.
- Nilai metrik kosong/non-finite diabaikan; nilai metrik yang tidak ada menjadi
  `null`, bukan nol.

### Hotspot dan heartbeat

- Hotspot memakai agregat **window 5 menit** dan aturan Decsa yang dipertahankan:
  inlet rata-rata di atas 27 °C, atau delta outlet-inlet lebih dari 5 °C di
  atas rata-rata delta rak lain pada window yang sama.
- Window hotspot diperbarui ketika microbatch memasukkan record ke window
  tersebut. Perubahan kondisi menghasilkan satu `active` atau `recovered`
  ketika status per rak berubah; record memuat `window_minutes: 5` dan batas
  window. Data contoh yang hanya tinggi pada satu menit tidak cukup jika
  rata-rata 5 menit tidak melewati aturan.
- `recovered` memerlukan data baru yang menunjukkan kondisi window tidak lagi
  aktif. Ketiadaan data tidak dianggap bukti suhu sudah pulih; heartbeat
  menangani perangkat yang diam.
- Spark menggabungkan Kafka stream dengan Spark `rate` tick. Tick memastikan
  `foreachBatch` tetap dijalankan setiap 10 detik walau Kafka tidak mengirim
  telemetri baru. Reducer memeriksa timeout `>120` detik pada batch kosong dan
  mengirim `active` sekali. Pesan baru dari perangkat mengirim `recovered`.
  Waktu heartbeat adalah waktu penerimaan/process time UTC, bukan timestamp
  sensor yang mungkin terlambat.

### PUE per jam dan per hari

- Bucket event-time UTC berdurasi 1 jam dan 1 hari dipertahankan lintas
  microbatch. Output terbaru pada bucket yang sama memperbarui nilai dashboard.
- `it_power_kw` dihitung dengan merata-ratakan sampel per perangkat PDU selama
  bucket, lalu menjumlahkan rata-rata antar-PDU. `cooling_power_kw` memakai
  cara yang sama untuk perangkat CRAC. PUE adalah
  `(it_power_kw + cooling_power_kw) / it_power_kw` untuk bucket yang sama.
- Definisi ini memakai **rata-rata daya terukur**, bukan integral energi.
  Interpretasinya mengasumsikan sampling antarperangkat cukup sebanding;
  interval tidak seragam dan sensor hilang tetap perlu diperiksa pada data
  nyata. PUE tidak dikeluarkan jika bucket belum memiliki sampel PDU dan CRAC
  atau total daya IT tidak positif.
- `updated_at`, `window_start`, dan `window_end` memakai ISO 8601 UTC dengan
  `Z`. Kafka output PUE tetap satu record terbaru per period; histori PUE
  harian dibangun terpisah dari telemetri mentah oleh ETL dan disajikan dari
  tabel fakta warehouse.

## Keterbatasan yang tetap ada

- Reducer berjalan di driver Spark dan mengoleksi record microbatch ke proses
  Python. Ini sengaja dibatasi untuk simulator lokal 22 perangkat; bukan
  implementasi terdistribusi untuk volume besar.
- State window dan lifecycle disimpan di memori proses. Belum ada checkpoint
  Spark untuk memulihkan state itu setelah container/reducer restart; restart
  dapat memulai window dan deteksi heartbeat dari awal.
- Tidak ada kebijakan watermark/late-data kelompok yang disepakati. State
  agregat dibatasi agar tidak tumbuh tanpa batas; data terlambat di luar masa
  retensi tidak akan ikut dalam snapshot kumulatif baru.
- Konsistensi exactly-once antara perubahan state driver dan write ke Kafka
  belum dibuktikan. Duplicate input/retry tetap perlu diverifikasi terhadap
  broker nyata.
- Unit test memanggil seam reducer langsung, bukan Spark `rate` source,
  Structured Streaming scheduler, serialization, broker, atau dashboard live.
  Pada 2026-12-07 runtime menghasilkan aggregate 1/5 menit, hotspot
  active/recovered, dan PUE; dashboard LIVE membaca output tersebut. Pemeriksaan
  ini belum membuktikan exactly-once, matematika semua record, heartbeat melalui
  skenario broker terkontrol, atau pemulihan setelah Spark restart.
- Dashboard menyimpan agregat terbaru per rak/window dan hotspot yang masih
  aktif, serta menampilkan event hotspot active/recovered 24 jam. PUE LIVE
  memakai record terbaru dari Kafka; tren PUE harian terpisah memakai fakta
  warehouse. Histori korelasi CPU/suhu/daya tetap kosong dan tidak diisi data
  demo dalam mode live.

## Bukti pengujian dan status

Tes unit yang sudah dijalankan:

- `python3 -m unittest discover -s tests -p test_streaming_processor.py -v`:
  5 tes lulus untuk window lintas microbatch, batas hotspot 5 menit,
  transisi active/recovered, heartbeat saat batch kosong, dan PUE lintas
  microbatch per jam/hari.
- Tes rule Spark dijalankan langsung dan lulus: deteksi hotspot, rumus PUE,
  PUE tidak tersedia saat daya IT nol, dan ambang heartbeat.
- Tes `dashboard.tests.test_kafka_snapshot` dijalankan di image Flask dengan
  fake consumer: 6 tes lulus, termasuk pemetaan `power_kw`/`updated_at`,
  pemulihan alert, dan histori tetap kosong. Ini bukan uji broker.
- `py_compile`, `docker compose --env-file .env.example --profile streaming
  config -q`, dan `git diff --check` lulus.

Docker context saat pemeriksaan adalah `default` pada
`unix:///var/run/docker.sock`, Engine `docker-desktop`. Read-only bind mount
repo berhasil dibaca dari container. Ini hanya membuktikan akses pada daemon
workspace saat ini; terminal Windows dapat memakai context/daemon berbeda.

Pipeline Kafka/Spark/dashboard **belum dinyalakan**. Snapshot lingkungan
terbaru sebelum uji menunjukkan sekitar 1.10 GiB `MemAvailable` dan swap
hampir penuh, sedangkan batas maksimum subset streaming 2,848 MiB. Jangan
menyamakan batas Compose dengan konsumsi aktual, tetapi runtime belum aman
untuk diuji pada snapshot tersebut. Perintah manual setelah editor ditutup ada
di [verifikasi-dashboard.md](./verifikasi-dashboard.md).

Tiket 01/08/09 tetap parsial sampai layanan live benar-benar berjalan,
record aktual dibandingkan di Kafka dan dashboard, output Spark diperiksa
terhadap data sumber, serta warehouse historis tersedia.
