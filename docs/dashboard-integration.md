# Kontrak Integrasi Dashboard

Dokumen ini mencatat interface dashboard pada repo kelompok setelah integrasi
tiket 04–08. Mode default stack adalah LIVE: data Kafka, quality report MongoDB,
dan ringkasan warehouse dibaca secara terpisah. Mode LIVE tidak mengganti data
yang kosong/gagal dengan fixture demo.

## Yang tersedia

- Service Compose `dashboard`, dapat diakses dari host pada
  `http://localhost:${DASHBOARD_PORT:-8501}`.
- `DASHBOARD_MODE=live` menjadi default Compose; `DASHBOARD_MODE=demo` hanya
  dipakai bila dipilih eksplisit untuk pemeriksaan UI.
- Web application Flask/Gunicorn berada pada `src/dashboard/web.py`; template
  HTML/CSS berada pada `src/dashboard/templates/dashboard.html`. Grafik SVG
  dibuat di server dari nilai valid dan menyertakan tooltip.
- View-model pada `src/dashboard/data.py` adalah `DashboardSnapshot`.
- Mode demo memberi label seluruh nilai sintetis sebagai `MODE DEMO`. Mode
  live membaca output Spark dari `datacenter.rack.aggregate`,
  `datacenter.alert`, dan `datacenter.pue`.
- `DashboardSnapshot.mode` membedakan `"DEMO"` dan `"LIVE"`. LIVE menampilkan
  status Kafka, MongoDB, dan warehouse; status unavailable/waiting tidak
  fallback ke demo.
- LIVE memisahkan hotspot yang masih aktif dari event hotspot `active`/`recovered`
  yang diterima selama 24 jam terakhir. Event alert dan PUE dibaca ulang dari
  awal topic saat provider dashboard baru dibuat; agregat memakai consumer
  terpisah yang mulai dari pesan terbaru agar tidak memutar ulang backlog besar.
- Kualitas ETL dibaca dari `pid_raw.quality_reports`; query warehouse membaca
  alert tujuh hari dan fakta PUE harian. Grafik historis CPU/suhu/daya tetap
  kosong karena query telemetri historis belum menjadi bagian skema warehouse.

## Bentuk `DashboardSnapshot` saat ini

Tabel ini mendokumentasikan bentuk Python yang benar-benar dipakai oleh halaman.
Satuan, arti metrik, dan aturan agregasi di bawah menjadi usulan mapping untuk
adapter; belum menjadi kontrak payload Spark atau schema warehouse.

| Field | Bentuk dan satuan saat ini | Timestamp/periode |
|---|---|---|
| `mode` | `"DEMO"` atau `"LIVE"`; menandai sumber snapshot, bukan field telemetri | Bukan timestamp data sumber |
| `generated_at` | `datetime` | Waktu pembuatan snapshot; demo memakai UTC timezone-aware |
| `one_minute`, `five_minute` | Tuple `RackAggregate`; `window_minutes` bernilai 1 atau 5; `inlet_c`/`outlet_c` °C, `cpu_pct` persen, `power_kw` kW; angka metrik boleh `None` | `observed_at` dipetakan dari `updated_at`; model tampilan tidak menyimpan batas window |
| `hotspots` | Tuple `Hotspot`; `average_inlet_c` dan `threshold_c` °C; nilai boleh `None` | `window_minutes` menyebut durasi deteksi; window start/end belum direpresentasikan |
| `recent_hotspots` | Tuple `HotspotEvent`; `status` adalah `active` atau `recovered`, dengan rack, window, suhu, ambang, dan waktu event | Event Kafka yang diterima dalam 24 jam terakhir, diurutkan terbaru lebih dahulu |
| `missing_heartbeats` | Tuple `MissingHeartbeat`; `device_id`, `last_seen_at`, `seconds_since_last_seen` detik | Waktu heartbeat terakhir; ambang deteksi harus disepakati dengan pemilik Spark |
| `pue_hourly`, `pue_daily` | Nilai `float | None`, rasio tanpa satuan | Satu ringkasan per jam dan per hari; timestamp/label periode belum ada di field ini |
| `history` | Tuple `HistoricalPoint`; `rack_id`, `cpu_pct` persen, `temperature_c` °C, `power_kw` kW; metrik boleh `None` | Satu `timestamp` per titik; di demo ada 24 titik per rak pada interval satu jam, LIVE tetap kosong |
| `quality_report` | `QualityReportSummary`; tiap injeksi berisi `inserted` dan `captured` non-negative integer | Window ETL dari `window_start` sampai `window_end`; report terbaru |
| `quality_status` | `waiting`, `connected`, atau `unavailable` | Koneksi MongoDB quality reports |
| `problematic_racks` | Tuple `ProblematicRack`; alert, hotspot, heartbeat dihitung sebagai integer | Query fakta alert dengan rentang tujuh hari |
| `daily_pue_trend` | Tuple `DailyPuePoint`; hari UTC, PUE rasio, daya fasilitas kW | Maksimal tujuh tanggal kalender terakhir |
| `warehouse_status` | `waiting`, `connected`, atau `unavailable` | Koneksi MySQL warehouse |

`build_demo_snapshot()` membuat tiga rak contoh dan 72 titik historis sintetis
(24 jam × 3 rak). Nilai ini hanya fixture untuk demonstrasi. Field
`temperature_c` pada historis belum diputuskan apakah akan memetakan inlet,
outlet, atau metrik suhu lain dari pipeline.

### Contoh input untuk adapter tampilan (ilustratif)

Berikut contoh ilustratif satu snapshot, bukan payload yang sudah diterima
dashboard dan bukan record Kafka aktual. Adapter live lokal mengubah record
sumber menjadi objek dataclass di atas. Field `mode` bukan data sumber;
snapshot demo menetapkannya ke `"DEMO"`, sementara adapter menetapkan mode
`"LIVE"` dan tidak memakai data demo sebagai fallback.

```json
{
  "generated_at": "2026-12-02T12:00:00Z",
  "one_minute": [
    {
      "window_minutes": 1,
      "observed_at": "2026-12-02T12:00:00Z",
      "rack_id": "R01",
      "inlet_c": 28.1,
      "outlet_c": 34.0,
      "cpu_pct": 76.0,
      "power_kw": 4.8
    }
  ],
  "five_minute": [
    {
      "window_minutes": 5,
      "observed_at": "2026-12-02T12:00:00Z",
      "rack_id": "R01",
      "inlet_c": 28.3,
      "outlet_c": 34.3,
      "cpu_pct": 74.0,
      "power_kw": 4.7
    }
  ],
  "hotspots": [
    {
      "rack_id": "R01",
      "window_minutes": 5,
      "average_inlet_c": 28.3,
      "threshold_c": 27.0
    }
  ],
  "missing_heartbeats": [
    {
      "device_id": "srv-01",
      "last_seen_at": "2026-12-02T11:56:00Z",
      "seconds_since_last_seen": 240
    }
  ],
  "pue_hourly": 1.42,
  "pue_daily": 1.49,
  "history": [
    {
      "timestamp": "2026-12-02T12:00:00Z",
      "rack_id": "R01",
      "cpu_pct": 76.0,
      "temperature_c": 28.1,
      "power_kw": 4.8
    }
  ]
}
```

**Kontrak payload Spark yang dipakai oleh salinan integrasi lokal, bukan
keputusan final kelompok:** timestamp output memakai ISO 8601 UTC `Z`;
`window_start` inklusif dan `window_end` eksklusif; `cpu_avg_pct` pada skala
0–100; daya dalam kW; suhu dalam °C. Agregasi window, definisi PUE, late data,
checkpoint, dan jaminan duplicate/retry masih perlu persetujuan kelompok.
Jangan menganggap nilai contoh sebagai hasil produksi.

### Data kosong dan tidak tersedia

- Tuple agregat/alert kosong menampilkan pesan bahwa data belum tersedia.
- Snapshot tanpa histori menampilkan pesan histori kosong; chart individual
  tanpa nilai numerik valid menampilkan empty state dan tidak membuat titik.
- Nilai metrik `None` ditampilkan sebagai `—` (atau “Belum tersedia” untuk
  PUE) dan dikeluarkan dari koordinat grafik. Nilai non-finite (`NaN`/infinity)
  juga tidak dipetakan pada grafik.
- `pue_hourly` dan `pue_daily` dari Kafka adalah scalar nilai terbaru. Riwayat
  PUE harian terpisah dibaca dari fakta warehouse.
- Jika Kafka tidak tersedia, mode live menampilkan status `unavailable` dan
  pesan error; tidak mengganti data dengan fixture demo. Cache lokal berisi
  record Kafka sebelumnya dapat tetap terlihat dengan peringatan stale.
- Jika Kafka tersambung tetapi belum ada output baru, status `waiting`
  ditampilkan dengan tabel/alert kosong. Consumer agregat memakai
  `auto_offset_reset=latest`; consumer alert/PUE memakai group khusus,
  `auto_offset_reset=earliest`, dan tidak commit offset agar status dan event
  24 jam dapat direkonstruksi dari Kafka saat dashboard dimulai ulang.
- Pada request pertama setelah dashboard baru dimulai, consumer Kafka dapat
  masih dalam proses bergabung ke group dan menampilkan `waiting`; halaman LIVE
  refresh otomatis setiap 10 detik dan akan menampilkan data setelah poll
  berikutnya.
- Consumer riwayat memproses maksimal 5.000 record per request; backlog lebih
  besar akan tertangkap bertahap pada refresh halaman. Snapshot mempertahankan
  agregat terbaru per rak/window, alert aktif, event hotspot 24 jam, dan nilai
  PUE terbaru per period. Event `recovered` menghapus hotspot aktif tetapi
  tetap muncul di daftar event.
- Mongo quality report dan query warehouse memiliki status sumber tersendiri;
  kegagalan satu sumber tidak mengganti atau menghapus snapshot Kafka.
- Salinan Spark menambahkan `power_kw` berdasarkan rata-rata per PDU dalam
  window dan jumlah rata-rata antar-PDU per rak. Semantik daya dan PUE dirinci
  di [integrasi pipeline](./integrasi-decsapipeline.md).
- Error provider yang tidak tertangani mengikuti error HTTP Flask (500).
  Retrying dan kebijakan stale cache teruji secara terbatas; semantik waktu
  Spark/consumer tetap perlu diverifikasi.

## Mapping data pada dashboard

Nama topic dan kontrak lokal berikut digunakan oleh adapter dashboard:

| Topic | Field sumber yang dipakai dashboard | Field dashboard / keterbatasan |
|---|---|---|
| `datacenter.rack.aggregate` | `window_minutes`, `rack_id`, `window_start`, `window_end`, `updated_at`, `inlet_avg_c`, `inlet_max_c`, `outlet_avg_c`, `cpu_avg_pct`, `power_kw` | `RackAggregate`; waktu ISO UTC, daya rak adalah jumlah rata-rata daya per PDU pada rak/window. |
| `datacenter.alert` | Hotspot: `status` (`active`/`recovered`), `rack_id`, `window_minutes`, `window_start`, `window_end`, `inlet_avg_c`, optional `reasons`; heartbeat: `status`, `device_id`, `last_seen_seconds`, `detected_at` | Hotspot aktif ditampilkan terpisah dari event active/recovered 24 jam; heartbeat active/recovered dipetakan ke daftar perangkat hilang. |
| `datacenter.pue` | `period` (`hour`/`day`), `window_start`, `window_end`, `updated_at`, `it_power_kw`, `cooling_power_kw`, `pue` | Nilai terakhir per period dipetakan ke scalar PUE Kafka; tren harian historis datang dari warehouse. |
| MongoDB `quality_reports` | `report_id`, `window_start`, `window_end`, `injections.{counter_reset,unit_inconsistent,heartbeat_missing}.{inserted,captured}` | Laporan kualitas terbaru, disertai status koneksi MongoDB. |
| Warehouse `fact_alert` | Query tujuh hari: `rack_id`, `location`, `alert_count`, `hotspot_count`, `heartbeat_count` | Rak diurutkan dari alert terbanyak. |
| Warehouse `fact_pue` | Fakta `period_grain='day'`: tanggal, `pue`, `facility_power_kw` | Tren PUE harian hingga tujuh tanggal kalender terakhir. |

`history` sengaja tetap kosong dalam mode live. Tidak ada record dari output
Kafka yang dipakai untuk mengaku sebagai histori warehouse atau korelasi
warehouse.

### Verifikasi runtime terbaru — 2026-12-07

- Dashboard LIVE menerima record aktual pada topic Spark aggregate, alert, dan
  PUE. Payload terbaru memuat agregat window 1 dan 5 menit serta PUE hourly/day.
- 18 tes dashboard dan 57 tes pipeline lulus; test runner `pytest` untuk suite
  pipeline dipasang hanya di container validasi disposable.
- Setelah dashboard dibangun ulang dan dimulai ulang, UI menampilkan nilai PUE
  LIVE dan event hotspot `Aktif`/`Pulih` dari 24 jam terakhir. Event terkini
  yang ada di topic sudah pulih, sehingga tabel hotspot aktif memang kosong;
  daftar event menunjukkan deteksi yang terjadi dan transisi pulih tanpa
  menyamarkannya sebagai kondisi aktif.
- Warehouse menampilkan tren PUE harian yang telah dimuat ETL. Histori
  telemetri CPU/suhu/daya tetap tidak tersedia di schema warehouse.
- Verifikasi ini membuktikan pembacaan record aktual dan pemetaan dashboard,
  bukan exactly-once, pemulihan Spark checkpoint, atau kelengkapan aturan
  heartbeat dalam sesi runtime.

`src/streaming_processor.py` menyimpan akumulator window lintas pemanggilan
batch, menerapkan hotspot pada window 5 menit, memancarkan transisi
active/recovered, dan memeriksa heartbeat pada batch kosong yang dipicu Spark
`rate` tick. PUE memakai bucket 1 jam/hari dan daya per rak diturunkan dari
rata-rata daya PDU. Unit test reducer tidak menggantikan pemeriksaan runtime
Spark/Kafka dan hasil numerik pada data yang benar-benar dijalankan.

## Usulan pembagian tanggung jawab

| Pemilik | Interface/lokasi yang perlu disepakati |
|---|---|
| Tiket 04 — Spark | Spark memiliki agregasi real-time 1/5 menit, hotspot/heartbeat, PUE jam/hari, dan tiga output Kafka. Dashboard hanya memetakan output; tidak menghitung ulang rules. |
| Tiket 05 — Storage/master | `src.raw_storage` menyimpan raw telemetry dan injection report ke MongoDB; `src.master_data` menyediakan seed device/rack/threshold MySQL. |
| Tiket 06 — ETL | Airflow menjalankan `pid_telemetry_etl`, mengubah suhu ke Celsius, menjaga raw data, membandingkan inserted/captured, dan menyimpan quality report. |
| Tiket 07 — Warehouse | `src.warehouse` memuat dimensi/fakta MySQL dan query rak bermasalah tujuh hari serta tren PUE harian. |
| Tiket 08 — Dashboard | Flask menggabungkan provider Kafka, Mongo quality, dan warehouse; label sumber/status tetap terpisah dan tidak memakai fallback demo di LIVE. |

## Batas yang perlu diketahui saat demo

1. Timestamp window Spark memakai UTC; `window_start` inklusif dan
   `window_end` eksklusif. Adapter menerima timestamp naive lama sebagai UTC.
2. Window/state reducer Spark disimpan di memori; restart dapat mengulang
   lifecycle dan belum memulihkan checkpoint reducer.
3. Dashboard menampilkan output Kafka terbaru, bukan histori telemetry
   warehouse. Histori yang tersedia adalah ringkasan alert 7 hari dan PUE
   harian.
4. Status connected menunjukkan sumber dapat dibaca, bukan validasi matematis
   semua agregat. Bandingkan sampel output dengan data sumber saat demo.

Nama field `DashboardSnapshot` adalah model tampilan lokal yang dapat
disesuaikan. Jangan menjadikan nama field, nilai contoh, atau PUE sintetis di
mode demo sebagai kontrak kelompok. Adapter live yang sudah ada memetakan
record sesuai source Decsa; jangan mengubah pemilik atau format output
komponen anggota lain secara sepihak.

## Resource

Dashboard dibatasi 384 MiB; Spark 1536 MiB; Airflow 2560 MiB; raw storage 192
MiB. Batas seluruh service yang dicantumkan README sekitar 7.09 GiB, sebelum
overhead Docker dan backfill one-off.
