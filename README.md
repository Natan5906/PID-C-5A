# Topik 5A — Rak Server

Status: integrasi lokal menggabungkan simulator, MQTT→Kafka, Spark, penyimpanan
MongoDB, master data MySQL, ETL Airflow, warehouse MySQL, dan dashboard LIVE.
`docker compose up` menjalankan service stack secara default. Gunakan
`scripts/demo.sh` untuk mengisi backfill tujuh hari, menunggu data tersimpan,
menjalankan ETL, dan menyiapkan tampilan dashboard LIVE. Hasil pengujian
runtime yang benar-benar sudah dijalankan dicatat terpisah; status container
saja bukan bukti kualitas output.

## Prasyarat

- Docker Desktop dengan Docker Compose v2 atau lebih baru.
- Windows dapat menggunakan Docker Desktop/WSL2. Port host hanya dipetakan ke
  loopback lokal.
- Target kelompok adalah komputer Windows dengan RAM 8 GB. Seluruh service
  pernah berjalan bersama pada Docker Engine workspace, tetapi perilaku dan
  headroom pada Windows/Docker Desktop 8 GB tetap perlu diuji di komputer
  target.

## Menjalankan seluruh stack

Jalankan perintah berikut dari root repository.

PowerShell:

```powershell
if (Test-Path .env) {
  Write-Output ".env already exists; keeping it."
} else {
  Copy-Item .env.example .env
}
docker compose config -q
docker compose up -d --build
docker compose ps
```

Linux/macOS/WSL:

```sh
if [ ! -f .env ]; then cp .env.example .env; fi
docker compose config -q
docker compose up -d --build
docker compose ps
```

Ganti semua nilai `replace-with-...` di `.env` dengan credential lokal yang
berbeda untuk tiap service. File `.env` diabaikan Git. Jangan menggunakan
password pribadi atau membagikan file tersebut.

`docker compose up` menyalakan Mosquitto, Kafka satu broker lokal, MongoDB,
MySQL master data, MySQL warehouse, consumer storage, bridge, simulator, Spark,
Airflow, dan dashboard live. Service `master-init` membuat/seed master data
secara idempoten. Dashboard default membaca output Kafka, laporan kualitas
MongoDB, dan ringkasan warehouse; sumber yang belum tersedia ditampilkan sebagai
kosong/error, bukan diganti angka demo. Buka `http://localhost:8501`.

Untuk menyiapkan data historis dan hasil ETL secara berurutan, jalankan:

Linux/macOS/WSL:

```sh
sh scripts/demo.sh
```

Skrip menunggu healthcheck, seed master data, mengirim 7 hari backfill
(satu sampel/perangkat/menit), menunggu seluruh pesan dan laporan masuk MongoDB,
memicu DAG ETL, dan menunggu hasilnya. Backfill memakai identitas tetap agar
pengulangan melakukan upsert. Skrip tidak menghapus named volume. Dashboard
memuat data live Kafka dan quality report, serta ringkasan alert/PUE harian
warehouse tujuh hari terakhir. Panel LIVE menampilkan hotspot aktif terpisah
dari event hotspot aktif/pulih 24 jam terakhir; PUE hourly/daily berasal dari
Spark dan tren harian dari warehouse.

Untuk demonstrasi UI tanpa menyalakan database/broker, pilih mode demo secara
eksplisit:

PowerShell:

```powershell
$env:DASHBOARD_MODE = "demo"
docker compose --env-file .env.example up -d --no-deps --build dashboard
Remove-Item Env:DASHBOARD_MODE
docker compose --env-file .env.example ps dashboard
```

Linux/macOS/WSL:

```sh
DASHBOARD_MODE=demo docker compose --env-file .env.example up -d --no-deps --build dashboard
docker compose --env-file .env.example ps dashboard
```

Buka `http://localhost:8501`. Halaman Flask menyediakan tabel agregat,
indikator hotspot/heartbeat/PUE, grafik garis CPU/suhu/daya per rak, serta
scatter korelasi CPU-suhu, CPU-daya, dan suhu-daya. Grafik dibuat sebagai SVG
server-side dan menampilkan tooltip nilai; nilai null atau tak terbatas tidak
dipetakan. Untuk menghentikan hanya dashboard gunakan
`docker compose --env-file .env.example stop dashboard`. Untuk memeriksa log,
gunakan `docker compose --env-file .env.example logs dashboard`.

Jalankan tes Flask dari root repository:

PowerShell:

```powershell
docker compose --env-file .env.example build dashboard
docker compose --env-file .env.example run --rm --no-deps -v "${PWD}/src/dashboard/tests:/app/dashboard/tests:ro" --entrypoint python dashboard -m unittest dashboard.tests.test_demo_snapshot dashboard.tests.test_flask_dashboard dashboard.tests.test_kafka_snapshot dashboard.tests.test_live_snapshot -v
```

Linux/macOS/WSL:

```sh
docker compose --env-file .env.example build dashboard
docker compose --env-file .env.example run --rm --no-deps -v "$(pwd)/src/dashboard/tests:/app/dashboard/tests:ro" --entrypoint python dashboard -m unittest dashboard.tests.test_demo_snapshot dashboard.tests.test_flask_dashboard dashboard.tests.test_kafka_snapshot dashboard.tests.test_live_snapshot -v
```

Jalankan tes pipeline (tidak memerlukan stack Compose aktif):

PowerShell:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r src/requirements-pipeline-test.txt
.\.venv\Scripts\python.exe -m pytest -q -p no:cacheprovider tests
```

Linux/macOS/WSL:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r src/requirements-pipeline-test.txt
.venv/bin/python -m pytest -q -p no:cacheprovider tests
```

Tes dashboard dan tes pipeline terpisah: tes dashboard dijalankan pada image
Compose dashboard seperti di atas; tes pipeline memakai dependency test di
venv lokal. Keduanya tidak memerlukan `.env` berisi credential asli.

Port dashboard dapat diubah lewat `DASHBOARD_PORT` di file yang dipilih dengan
`--env-file` (gunakan `.env` untuk stack lokal penuh atau `.env.example` untuk
demo mandiri). Stack penuh memakai mode `live`; mode `demo` hanya dipilih
eksplisit untuk pemeriksaan UI terisolasi.

## Kontrak data dan pengecekan

Telemetri mentah mempertahankan kontrak perangkat `device_id`, `device_type`,
`timestamp`, `rack_id`, dan `data`. Simulator menambahkan metadata opsional
`run_id` dan `cycle_number` untuk idempotensi backfill serta pencocokan laporan.
Laporan injeksi diterbitkan terpisah pada MQTT
`pid/datacenter/injection-report`, diteruskan ke Kafka
`datacenter.injection_report`, lalu disimpan di MongoDB. Data mentah masuk ke
`datacenter.telemetry` dan koleksi `pid_raw.telemetry_raw`.

Spark membaca Kafka raw dan menulis `datacenter.rack.aggregate`,
`datacenter.alert`, dan `datacenter.pue`. Airflow DAG `pid_telemetry_etl`
menormalisasi telemetri, menghasilkan quality report inserted-vs-captured,
menulis staging dan fakta/dimensi MySQL. Dashboard live memperlihatkan output
Kafka, quality report terbaru, rak bermasalah 7 hari, serta tren PUE harian.
Histori chart metrik mentah tidak diklaim tersedia di warehouse.

Periksa status dan log dengan `docker compose ps` dan
`docker compose logs simulator bridge raw-storage spark airflow`. `docker
compose ps` hanya menunjukkan proses hidup; gunakan `sh scripts/demo.sh` untuk
memverifikasi alur sampai ETL dan UI. Schema serta batas interpretasi dijelaskan
di [`docs/integrasi-decsapipeline.md`](docs/integrasi-decsapipeline.md).

MySQL master data dan MySQL warehouse adalah instance terpisah:
service `mysql` menyimpan database `pid_master`, sedangkan service `warehouse`
menyimpan database `pid_warehouse`. Kredensial dan named volume juga terpisah.

Perintah `docker compose config -q` memeriksa konfigurasi tanpa memulai
container. `docker compose ps` menunjukkan status dan healthcheck masing-masing
layanan. Gunakan `docker compose logs <service>` untuk memeriksa error startup
tanpa menghapus data atau volume.

## Jaringan, port, dan data

Container berada pada jaringan Compose `pid`; gunakan DNS service dan port
internal dari container lain:

| Layanan | Nama di jaringan Compose | Port internal | Port host default |
|---|---|---:|---:|
| MQTT (Mosquitto) | `mqtt` | 1883 | 1883 |
| Kafka internal | `kafka` | 29092 | 9092 (external listener) |
| MongoDB | `mongodb` | 27017 | 27017 |
| MySQL master data | `mysql` | 3306 | 3307 |
| MySQL warehouse | `warehouse` | 3306 | 3308 |
| Dashboard live/demo | `dashboard` | 8501 | 8501 |
| Airflow UI | `airflow` | 8080 | 8080 |

Semua port host terikat ke `127.0.0.1`. Kedua service MySQL memakai port
internal 3306, tetapi port host terpisah: 3307 untuk master data dan 3308 untuk
warehouse. Jika port sedang dipakai, ubah port host yang sesuai di `.env`;
port internal antarkontainer tetap. Klien pada host mengakses Kafka melalui
`localhost:9092`, sedangkan aplikasi dalam Compose menggunakan `kafka:29092`.

Data broker dan database disimpan pada named volumes Compose. `docker compose
down` menghentikan stack tetapi mempertahankan volume. Jangan gunakan
`docker compose down -v` jika data perlu dipertahankan.

Mosquitto menggunakan anonymous access untuk jaringan lokal development saja.
Jangan membuka port broker/database ke jaringan publik; kontrak autentikasi dan
kebijakan deployment perlu disepakati jika akses lintas host dibutuhkan.

## Konfigurasi dan resource

Versi image ditentukan pada `docker-compose.yml`. Service pipeline/storage/
Airflow menambah sekitar 4,512 MiB (Spark 1536 MiB, Airflow 2560 MiB, raw
storage 192 MiB, bridge 128 MiB, simulator 96 MiB); ditambah 2752 MiB service
dasar menjadi sekitar 7,264 MiB (7.09 GiB), belum termasuk overhead Docker dan
proses backfill one-off. Ini batas awal, bukan hasil ukur beban. Uji ulang pada
mesin target Windows/Docker Desktop 8 GB dan jangan menghapus service wajib
untuk menyamarkan kebutuhan resource.

Untuk mengurangi overhead subset lokal, Kafka memakai satu partisi default
untuk topic baru dan Spark memakai dua shuffle partitions. Driver Spark
dibatasi 768 MiB; simulator tetap menggunakan skala wajib 22 perangkat dengan
interval 1 detik. Pengaturan partisi hanya berdampak pada topic baru dan tidak
mengubah partisi topic pada volume yang sudah ada.

## Serah terima dan deliverable

Paket kerja mandiri, format data dashboard yang masih berupa usulan, dan
langkah integrasi dicatat di
[`docs/serah-terima-reinhad.md`](docs/serah-terima-reinhad.md). Kerangka
laporan, outline slide, dan skenario video berada di
[`docs/laporan-akhir-kerangka.md`](docs/laporan-akhir-kerangka.md),
[`docs/outline-slide-demo.md`](docs/outline-slide-demo.md), dan
[`docs/skenario-video-demo.md`](docs/skenario-video-demo.md). Dokumen tersebut
adalah template; isi hasil, temuan, milestone, dan kontribusi hanya setelah
ada bukti dari pekerjaan nyata anggota.

## Troubleshooting awal

- **Port sudah digunakan:** ubah nilai port host di `.env`, lalu jalankan
  `docker compose up -d` kembali.
- **Layanan belum healthy:** jalankan `docker compose ps` dan
  `docker compose logs <service>` untuk melihat status dan pesan layanan.
- **Variabel belum diisi:** pastikan `.env` dibuat dari `.env.example` dan
  setiap placeholder password diganti.
- **Aplikasi di Windows tidak bisa terhubung:** gunakan `localhost:<port host>`
  dari host; gunakan nama service dan port internal hanya dari container pada
  jaringan Compose.
- **Data lokal perlu dipertahankan:** hentikan dengan `docker compose down`
  tanpa flag `-v`.

Untuk menghentikan stack tanpa menghapus data gunakan `docker compose down`;
named volume tetap tersimpan. Jangan gunakan `docker compose down -v` jika data
perlu dipertahankan. Airflow memakai login lokal dari `.env`.
