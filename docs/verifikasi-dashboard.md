# Verifikasi Dashboard Flask — 2026-12-02

## Lingkup

Build dan uji service `dashboard` dalam mode demo saja. Data disediakan melalui
adapter `DashboardSnapshot`; tidak ada pembacaan dari Spark, Kafka, MySQL
master, atau warehouse. Ini bukan uji integrasi pipeline end-to-end.

## Pengujian

| Perintah / pemeriksaan | Hasil |
|---|---|
| `docker compose --env-file .env.example run --rm --no-deps -v "$(pwd)/src/dashboard/tests:/app/dashboard/tests:ro" --entrypoint python dashboard -m unittest dashboard.tests.test_demo_snapshot dashboard.tests.test_flask_dashboard -v` | Lulus, 7 tes; mencakup snapshot demo, render dashboard, data kosong/null, dan penolakan mode live yang belum tersedia. |
| `python3 -m py_compile src/dashboard/data.py src/dashboard/web.py src/dashboard/tests/test_demo_snapshot.py src/dashboard/tests/test_flask_dashboard.py` | Lulus, exit code 0. |
| `docker compose --env-file .env.example config -q` | Lulus, exit code 0. |
| `docker compose --env-file .env.example build dashboard` | Image Flask berhasil dibangun dari `python:3.12-slim`; dependency yang dipakai adalah Flask dan Gunicorn, bukan Streamlit. |
| `docker compose --env-file .env.example run --rm --no-deps --entrypoint python dashboard -c "import importlib.util, flask, gunicorn; assert importlib.util.find_spec('streamlit') is None; print('Flask', flask.__version__); print('Gunicorn', gunicorn.__version__); print('Streamlit dependency: absent')"` | Melaporkan Flask 3.1.1, Gunicorn 23.0.0, dan Streamlit tidak terpasang. Flask mengeluarkan deprecation warning untuk `__version__`; pemeriksaan tetap exit code 0. |
| `docker compose --env-file .env.example up -d --force-recreate --wait --wait-timeout 90 dashboard` | Image final dijalankan ulang dan dashboard healthy; hanya service dashboard dijalankan. MySQL master dan warehouse tetap berhenti. |
| `curl -fsS -o /dev/null -w 'healthz_http=%{http_code}\n' http://127.0.0.1:8501/healthz` | Menghasilkan `healthz_http=200`. |
| Smoke test HTML final melalui `curl -fsS http://127.0.0.1:8501/` | HTML 111,293 byte menampilkan `MODE DEMO`, 12 SVG, 432 titik `data-point`, dan 9 garis `data-line`. |
| Snapshot `docker stats --no-stream --format 'dashboard_memory={{.MemUsage}}' pid-c-5a-dashboard-1` pada verifikasi image sebelumnya | `39.07MiB / 384MiB` setelah halaman dimuat; bukan uji beban puncak. |
| Browser smoke test dari image sebelumnya | Browser accessibility tree menampilkan judul grafik dan nilai titik data pada build sebelum perubahan ID chart unik. Image final kemudian diuji ulang dengan healthcheck dan pemeriksaan HTML di atas, bukan browser. |

## Verifikasi demo mandiri sesuai README — 2026-12-02

| Perintah / pemeriksaan | Hasil |
|---|---|
| `docker compose --env-file .env.example up -d --build dashboard` | Lulus; service dashboard healthy. `docker compose ps` hanya menampilkan dashboard, tidak menyalakan broker atau database. |
| `curl -fsS -o /dev/null -w 'dashboard_http=%{http_code}\n' http://127.0.0.1:8501/` dan pemeriksaan `/healthz` yang sama | `dashboard_http=200`, `healthz_http=200`. |
| HTML dari `curl -fsS http://127.0.0.1:8501/` | Label `MODE DEMO`, 12 SVG, 432 titik `data-point`, 9 garis `data-line`. |
| `docker stats --no-stream --format 'dashboard_memory={{.MemUsage}}' pid-c-5a-dashboard-1` | Snapshot `61.91MiB / 384MiB` setelah beberapa permintaan HTTP; bukan uji beban. |
| Tes yang didokumentasikan README: `docker compose --env-file .env.example run --rm --no-deps -v "$(pwd)/src/dashboard/tests:/app/dashboard/tests:ro" --entrypoint python dashboard -m unittest dashboard.tests.test_demo_snapshot dashboard.tests.test_flask_dashboard -v` | Lulus, 7 tes. |
| `docker compose --env-file .env.example config -q`, `py_compile` untuk modul dashboard/tes, dan `git diff --check` | Lulus. |
| `docker compose --env-file .env.example stop dashboard`, lalu `docker compose --env-file .env.example ps` | Dashboard berhenti; tidak ada container proyek yang berjalan. Tidak ada volume yang dihapus. |

Tes Flask menggunakan tiga bentuk data:

- **Valid:** model demo normal; hasil HTML memuat beberapa titik terpetakan
  pada grafik garis CPU dan scatter CPU/suhu.
- **Kosong:** tuple agregat/alert/history kosong dan PUE `None`; halaman
  mengembalikan pesan kosong yang sesuai serta tidak membuat titik grafik.
- **Null:** nilai CPU/suhu/daya yang hilang diabaikan saat menentukan
  koordinat. Data valid yang tersisa tetap tergambar; PUE null ditampilkan
  sebagai tidak tersedia.

## Batas hasil

- Tes membuktikan render Flask dan grafik SVG untuk data in-memory yang
  disediakan oleh test adapter/demo; bukan real-time data atau warehouse
  historis.
- Tidak ada tes Kafka/Spark/MySQL, schema warehouse, atau jalur end-to-end.
- Service dashboard memiliki batas memori 384 MiB. Snapshot pemakaian dan
  browser diuji setelah halaman dimuat; ini bukan uji beban puncak.
- Docker Engine di lingkungan validasi menyediakan sekitar 3.65 GiB, bukan
  Windows/Docker Desktop RAM 8 GB. Startup seluruh core stack belum diuji.
- Verifikasi demo mandiri menggunakan `.env.example` sebagai sumber interpolasi
  Compose; tidak membuat file `.env` lokal dan tidak membutuhkan credential
  aktual untuk menjalankan service dashboard saja.
- Tes Flask memverifikasi `DASHBOARD_MODE` selain `demo` ditolak dengan HTTP
  503; mode live belum boleh menyajikan data contoh seolah-olah data produksi.

## Kesimpulan

Kriteria lokal untuk build, healthcheck, render dashboard Flask, dan tampilan
data contoh valid/kosong/null diverifikasi sebagaimana tabel di atas. Container
dashboard dihentikan setelah pemeriksaan; MySQL master/warehouse tetap berhenti.
Tiket 08 tetap parsial sampai output Spark dan schema warehouse disepakati dan
diintegrasikan. Tiket 01 tetap parsial; hasil ini tidak membuktikan seluruh
core stack atau startup gabungan.

## Adapter Kafka live dan validasi profile pipeline — 2026-12-06

| Perintah / pemeriksaan | Hasil |
|---|---|
| `python3 -m unittest dashboard.tests.test_demo_snapshot dashboard.tests.test_flask_dashboard dashboard.tests.test_kafka_snapshot -v` di image dashboard | 13 tes lulus. Mencakup mode demo, payload Kafka contoh, agregat/alert/PUE, data kosong/null, status unavailable/waiting, heartbeat recovery, dan halaman live berisi data. Consumer diganti fake; bukan tes broker. |
| `docker compose --env-file .env.example --profile streaming config -q` | Lulus; service profile streaming muncul bersama base services dan Spark memiliki `mem_limit` 1536 MiB. |
| `importlib.util.find_spec()` untuk `src.simulator`, `src.bridge`, `src.spark_streaming` | Masing-masing menunjuk file `.py` yang disalin; folder placeholder tidak menutupi modul. |
| `python -m pytest -q -p no:cacheprovider /app/tests` di pipeline image dengan `requirements-pipeline-test.txt` | 10 tes Decsa lulus. Tes mencakup simulator, bridge, dan fungsi rules, bukan `process_batch` atau Kafka/Spark end-to-end. |
| `docker compose --env-file .env.example --profile streaming build spark` pertama | Gagal saat `apt-get install openjdk-17-jre-headless`: `python:3.12-slim` terbaru menggunakan Debian Trixie, yang tidak menyediakan paket tersebut. |
| Retry build setelah `src/pipeline.Dockerfile` dipin ke `python:3.12-slim-bookworm` | Berhasil; Java `17.0.21.1`, PySpark `3.5.0`, dan import modul simulator/bridge/rules/streaming tersedia. |

Build pipeline berhasil setelah base image disesuaikan. Belum ada Kafka broker,
Spark query, simulator, atau dashboard mode live yang dijalankan terhadap data
aktual. Tes adapter memakai fixture mengikuti kode Decsa dan membuktikan
kontrak teknis adapter saja.

Profile streaming memiliki batas Compose sekitar 4512 MiB. Docker Engine sesi
validasi menyediakan sekitar 3.65 GiB, sehingga startup gabungan tidak
dijalankan. Resource host tidak diubah. Batasan dan temuan logic Spark ada di
[integrasi-decsapipeline.md](./integrasi-decsapipeline.md); hasil tersebut
membuat agregat, PUE, dan alert output tetap belum terverifikasi secara domain.

Saat menjalankan `docker compose run` untuk memeriksa image Spark, Compose
membuat named volume kosong `pid-c-5a_kafka_storage` dari deklarasi proyek,
meskipun service Kafka tidak dijalankan. Volume tidak dihapus atau digunakan
untuk data selama verifikasi.

Container `pid-c-5a-dashboard-1` yang sudah ada saat pemeriksaan dibuat pada
2026-12-02 dan masih healthy dengan image lama
`sha256:5ef95971307edbee3991bc94e993b341d556484ae7290aaee51fccfdfacce914`.
Image yang baru dibangun adalah
`sha256:dbce8edfef240ac82b50a26482c29b06d5f378898ae1f08cb6e782b05701a138`.
Container lama tidak dihentikan atau direkreasi agar tidak mengganggu proses
yang sudah berjalan; tes dijalankan pada image baru melalui container
sementara. Karena itu service pada port 8501 belum menerapkan adapter live
terbaru.

## Pembaruan uji resource dan dashboard — 2026-12-06

### Dashboard terbaru, tetap mode demo

| Perintah / pemeriksaan | Hasil |
|---|---|
| `DASHBOARD_MODE=demo docker compose --env-file .env.example up -d --build --no-deps --wait --wait-timeout 90 dashboard` | Sukses; hanya service dashboard direkreasi dari image terbaru. |
| `docker exec pid-c-5a-dashboard-1 printenv DASHBOARD_MODE` | `demo`. |
| `curl -fsS -o /dev/null -w 'healthz_http=%{http_code}\n' http://127.0.0.1:8501/healthz` | `healthz_http=200`; Compose melaporkan `healthy`. |
| Halaman `/` dan `docker inspect`/`docker image inspect` | Halaman memuat `MODE DEMO`; container memakai image terbaru `sha256:d5fbe109fc0674a7ebfe6d6e8890e9adc0b9f069ca5c146c3c71744c16f005eb`. |
| `docker stats --no-stream` | Dashboard memakai `47.17MiB / 384MiB` (12.28%) dan CPU `0.04%` pada snapshot, bukan benchmark beban. |

### Alokasi resource dan keputusan uji terbatas

| Pemeriksaan | Nilai |
|---|---|
| Kapasitas Docker | 3,918,151,680 byte (sekitar 3.65 GiB), 12 CPU. |
| Memori host saat diperiksa (`free -h`) | Total 3.6 GiB; sekitar 1.3 GiB available. Swap 1.0 GiB hampir penuh (sekitar 11 MiB free). |
| Batas memori Compose per service | `mqtt` 64 MiB; `kafka` 640 MiB; `dashboard` 384 MiB; `simulator` 96 MiB; `bridge` 128 MiB; `spark` 1536 MiB; `mongodb` 384 MiB; `mysql` dan `warehouse` masing-masing 640 MiB. |
| Batas CPU Compose | Tidak ada service yang menentukan `cpus`; semuanya tidak dibatasi oleh konfigurasi Compose. |
| Jumlah batas maksimum semua base service | 2752 MiB. |
| Jumlah batas maksimum profile streaming penuh | 4512 MiB, lebih besar dari alokasi Docker. |
| Subset uji MQTT → Kafka → Spark → dashboard (`mqtt`, `kafka`, `simulator`, `bridge`, `spark`, `dashboard`) | Maksimum 2848 MiB; mengecualikan MongoDB, MySQL master, dan warehouse. |

Batas di atas adalah maksimum konfigurasi, bukan konsumsi aktual. Saat snapshot
diambil, hanya dashboard proyek yang berjalan; MySQL dan warehouse berhenti,
sedangkan MQTT, Kafka, simulator, bridge, dan Spark belum dijalankan. Aktual
dashboard 47.17 MiB tidak dapat dipakai untuk menyimpulkan konsumsi aktual
Spark/Kafka.

Konfigurasi perintah terbatas yang disiapkan (belum dijalankan):

```sh
DASHBOARD_MODE=live docker compose --env-file .env.example \
  --profile streaming up -d mqtt kafka dashboard bridge spark simulator
```

PowerShell: set `$env:DASHBOARD_MODE='live'` sebelum command tersebut. Pemilihan
service ini tidak menyalakan MongoDB, MySQL master, atau warehouse. Namun,
batas subset 2848 MiB melebihi sekitar 1.3 GiB memori host yang available dan
swap hampir habis; karena itu pipeline dan mode live **tidak dijalankan** agar
tidak memicu OOM atau mengganggu layanan yang sudah ada. Tidak ada log
kegagalan runtime pipeline karena belum ada runtime pipeline yang dicoba.

Belum ada bukti pesan simulator sampai ke topic output Kafka, pembacaan dari
consumer dashboard live, atau perbandingan nilai sumber dan HTML. Tes fake
consumer serta tes rules tetap hanya bukti unit/adapter. Kebenaran perhitungan
Spark belum dinilai; temuan window microbatch, PUE, heartbeat, dan hotspot
lifecycle tetap terbuka seperti tercatat di
[integrasi-decsapipeline.md](./integrasi-decsapipeline.md). Volume dan data
tidak dihapus.

## Diagnosis tekanan memori sebelum uji live — 2026-12-06

Snapshot diambil pada `2026-12-06T10:03:15Z`. Pembacaan Linux di bawah berasal
dari lingkungan WSL/Docker yang terlihat oleh workspace, bukan pengukuran
memori fisik Windows.

| Pemeriksaan | Hasil aktual |
|---|---|
| `/proc/meminfo` | `MemTotal` 3,826,320 kB; `MemAvailable` 1,292,336 kB (sekitar 1.23 GiB). |
| Swap Linux | Total 1,048,576 kB; tersisa 176 kB, jadi praktis penuh. |
| Docker Engine | Alokasi 3,918,151,680 byte (sekitar 3.65 GiB), 12 CPU. Ini kapasitas Engine, bukan konsumsi proses. |
| Cgroup lingkungan | `memory.current` 2,409,848,832 byte; `memory.swap.current` 634,122,240 byte; `memory.max` dan `memory.swap.max` tidak dibatasi. `memory.events` melaporkan nol `oom` dan `oom_kill`. |
| `docker stats --no-stream` | Hanya `pid-c-5a-dashboard-1` berjalan: 51.39 MiB dari batas 384 MiB, CPU 0.05%. Broker, simulator, bridge, dan Spark tidak berjalan. |

Proses terbesar pada snapshot `ps` adalah keluarga VS Code Server/Copilot:

| Proses (RSS) | RSS kira-kira |
|---|---:|
| Node di `/vscode/vscode-server/` (PID 1003) | 415 MiB |
| Node di `/vscode/vscode-server/` (PID 1014) | 334 MiB |
| Node di `/vscode/vscode-server/` (PID 2029) | 323 MiB |
| `copilot-runtime` di instalasi VS Code Server (PID 1188) | 284 MiB |
| `dockerd` / `containerd` | 83 / 44 MiB |
| Proses Gunicorn dashboard | sekitar 38 MiB |

RSS bukan angka pemakaian unik: halaman bersama dapat dihitung lebih dari
sekali. Snapshot ini menunjukkan proses VS Code Server/Copilot sebagai
pengguna terbesar yang terlihat; bukan bukti bahwa Docker pipeline
menyebabkan tekanan. Container pipeline memang belum dijalankan. Alasan
langsung untuk menunda uji adalah headroom Linux yang rendah dan swap yang
hampir penuh. Tidak ditemukan OOM aktif.

`powershell.exe`/telemetri Windows tidak tersedia dari workspace ini. Karena
itu pemakaian memori fisik Windows dan proses Windows yang dominan belum dapat
ditentukan; `MemAvailable` di atas hanya pandangan Linux WSL/Docker.

### Kelayakan subset dan konfigurasi kecil

Subset tanpa database (`mqtt`, `kafka`, `dashboard`, `bridge`, `spark`,
`simulator`) memiliki batas maksimum Compose 2,848 MiB. Batas maksimum bukan
konsumsi aktual, tetapi `MemAvailable` saat ini hanya sekitar 1.23 GiB dan
swap hampir habis. Menjalankannya sekarang berisiko membuat lingkungan makin
tertekan, jadi tidak dicoba. Tidak ada log kegagalan runtime; startup tidak
dijalankan.

Konfigurasi yang tersedia untuk subset:

- Kafka heap dibatasi `-Xms256M -Xmx384M`; default partisi topic baru adalah 3.
- Spark menggunakan driver 768 MiB dan batas container 1,536 MiB. Aplikasi
  memproses microbatch tiap 10 detik dan belum menetapkan
  `spark.sql.shuffle.partitions`, sehingga Spark memakai default 200.
- Simulator tetap memakai konfigurasi yang ada: interval default 1 detik dan
  skala perangkat dari `src/config/simulator.example.yaml`.

Untuk mesin anggota yang lebih memadai, usulan override lokal (belum
diterapkan atau diuji) dapat mengurangi overhead partisi tanpa mengganti Spark
atau menurunkan skala simulator:

```yaml
services:
  kafka:
    environment:
      KAFKA_NUM_PARTITIONS: "1"
  spark:
    environment:
      PYSPARK_SUBMIT_ARGS: "--driver-memory 768m --conf spark.sql.shuffle.partitions=2 pyspark-shell"
```

`KAFKA_NUM_PARTITIONS` hanya mengubah default partisi bagi topic yang dibuat
otomatis; tidak mengubah partisi topic yang sudah ada pada volume. Jangan
menghapus volume untuk menerapkan override ini. Pengaturan tersebut
diperkirakan mengurangi overhead tugas/partisi, bukan menjamin proses akan muat
atau memperbaiki semantik perhitungan Spark.

### Runbook untuk komputer anggota lain

1. Utamakan komputer dengan RAM fisik 16 GB. Sebelum menyalakan layanan,
   periksa memori Windows melalui Task Manager atau PowerShell, alokasi Docker
   Desktop, lalu `MemAvailable` dan swap di lingkungan Linux/WSL. Contoh
   pembacaan di PowerShell:

   ```powershell
   Get-CimInstance Win32_OperatingSystem | Select-Object TotalVisibleMemorySize, FreePhysicalMemory
   docker info --format '{{.MemTotal}}'
   ```

   Jangan ubah alokasi secara otomatis; tunda bila Linux/WSL memiliki memori
   tersedia mendekati atau di bawah batas subset 2,848 MiB atau swap hampir
   penuh. Sisakan headroom tambahan.
2. Branch kerja belum dipush. Dari komputer sumber, bundle hanya berisi commit
   branch `foundation-reinhad`; edit identitas di
   `docs/laporan-akhir-kerangka.md` yang belum di-commit tidak termasuk:

   ```sh
   git bundle create /path-transfer/foundation-reinhad.bundle foundation-reinhad
   git bundle verify /path-transfer/foundation-reinhad.bundle
   ```

   Setelah menyalin bundle ke komputer anggota dan meng-clone repository
   kelompok, ambil branch tersebut:

   ```sh
   git fetch /path-transfer/foundation-reinhad.bundle foundation-reinhad:refs/heads/foundation-reinhad
   git switch foundation-reinhad
   git status --short --branch
   ```

   Jangan men-stage atau menimpa edit identitas laporan yang sudah ada.
3. Jika sumber daya cukup, buat override di luar repository dengan YAML di
   atas, lalu jalankan hanya subset berikut dari PowerShell. Jangan sertakan
   MongoDB, MySQL master, atau warehouse:

   ```powershell
   $env:DASHBOARD_MODE = "live"
   docker compose --env-file .env.example -f docker-compose.yml -f C:/transfer/compose.small.yml --profile streaming up -d --build mqtt kafka dashboard bridge spark simulator
   docker compose --env-file .env.example -f docker-compose.yml -f C:/transfer/compose.small.yml --profile streaming ps
   docker stats --no-stream
   docker compose --env-file .env.example -f docker-compose.yml -f C:/transfer/compose.small.yml --profile streaming logs --tail=100 mqtt kafka bridge spark simulator dashboard
   ```

4. Buktikan record raw dan output Kafka aktual dengan console consumer, lalu
   periksa halaman `http://localhost:8501/` dalam mode live:

   ```powershell
   docker compose --env-file .env.example -f docker-compose.yml -f C:/transfer/compose.small.yml --profile streaming exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic datacenter.telemetry --property print.timestamp=true --max-messages 1 --timeout-ms 30000
   docker compose --env-file .env.example -f docker-compose.yml -f C:/transfer/compose.small.yml --profile streaming exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic datacenter.rack.aggregate --property print.timestamp=true --max-messages 1 --timeout-ms 30000
   docker compose --env-file .env.example -f docker-compose.yml -f C:/transfer/compose.small.yml --profile streaming exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic datacenter.alert --property print.timestamp=true --max-messages 1 --timeout-ms 30000
   docker compose --env-file .env.example -f docker-compose.yml -f C:/transfer/compose.small.yml --profile streaming exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic datacenter.pue --property print.timestamp=true --max-messages 1 --timeout-ms 30000
   ```

   Jalankan consumer setelah simulator aktif agar record baru tertangkap, bukan
   record lama dari volume. Simpan record dan timestamp untuk dibandingkan;
   status service healthy saja bukan bukti aliran data. Schema saat ini juga
   memiliki mismatch yang perlu dicatat: output agregat Spark tidak
   menyertakan `power_kw`, sementara adapter dashboard membaca field tersebut.
   Jadi jangan menyatakan daya tampil/terverifikasi sebelum kontrak ini
   diselaraskan. Hasil koneksi data harus dipisahkan dari validasi kebenaran
   window, PUE, dan lifecycle alert.
5. Setelah bukti dikumpulkan, kembalikan dashboard ke mode demo bila layanan
   akan dibiarkan menyala, lalu hentikan subset tanpa menghapus data:

   ```powershell
   $env:DASHBOARD_MODE = "demo"
   docker compose --env-file .env.example -f docker-compose.yml -f C:/transfer/compose.small.yml up -d --no-deps --force-recreate dashboard
   docker compose --env-file .env.example -f docker-compose.yml -f C:/transfer/compose.small.yml --profile streaming stop mqtt kafka dashboard bridge spark simulator
   ```

   Jangan gunakan `down -v`.

Langkah di atas adalah panduan yang belum dijalankan. Pipeline live, uji
dashboard live, dan validasi Spark tetap belum berhasil dibuktikan pada
lingkungan ini.

## Perbaikan reducer streaming dan rencana uji lokal — 2026-12-06

### Pemeriksaan yang dijalankan setelah perbaikan

| Perintah / pemeriksaan | Hasil aktual |
|---|---|
| `python3 -m unittest discover -s tests -p 'test_streaming_processor.py' -v` | 5 tes reducer lulus: agregasi lintas batch, hotspot berbasis rata-rata window 5 menit, transisi active/recovered, heartbeat pada batch kosong dan recovery, serta PUE lintas batch. |
| Python assertion langsung atas `hotspot_for_rack`, `calculate_pue`, dan `heartbeat_alert` | 5 assertion lulus, termasuk PUE unavailable saat daya IT nol dan heartbeat hanya setelah 120 detik. |
| `docker compose --env-file .env.example build dashboard` | Image Flask terbaru berhasil dibangun. |
| `docker compose --env-file .env.example run --rm --no-deps -v "${PWD}/src/dashboard/tests:/app/dashboard/tests:ro" --entrypoint python dashboard -m unittest dashboard.tests.test_kafka_snapshot -v` | 6 tes adapter lulus menggunakan fake consumer; bukan koneksi broker nyata. Kasus Kafka unavailable menghasilkan log peringatan yang diharapkan. |
| `python3 -m py_compile src/streaming_processor.py src/spark_streaming.py src/spark_rules.py src/dashboard/kafka_snapshot.py tests/test_streaming_processor.py tests/test_spark_rules.py` | Lulus, exit code 0. |
| `docker compose --env-file .env.example --profile streaming config -q` | Lulus, exit code 0. |
| `git diff --check` | Lulus, exit code 0. |
| `python3 -m unittest discover -s tests -p 'test_*.py' -v` | Tidak lulus sebagai suite gabungan: 5 tes reducer lulus, tetapi import `test_bridge` dan `test_simulator` gagal karena `paho-mqtt` tidak terpasang pada Python host. Ini keterbatasan dependency test host, bukan kegagalan tes reducer. Tidak memasang dependency baru. |
| `python3 -m unittest dashboard.tests.test_kafka_snapshot -v` pada Python host | Tidak dapat mengimpor package `dashboard` karena source dashboard berada di `src/dashboard`; tes yang relevan berhasil dijalankan pada image Flask yang baru dibangun di atas. |

Tes reducer menguji seam `StreamingProcessor.process_batch(records, now)`.
Tes tersebut tidak menguji Spark scheduling, `rate` source, Kafka serialization,
restart/recovery state, broker, atau dashboard live. Perhitungan lulus pada
fixture unit; pipeline nyata dan akurasi terhadap record simulator tetap belum
diverifikasi.

### Runbook lokal setelah editor disimpan dan ditutup

Jalankan dari PowerShell pada root repository setelah pekerjaan disimpan.
Perintah awal berikut memastikan terminal Windows memakai Docker daemon yang
dimaksud dan daemon dapat membaca file proyek melalui bind mount; jangan
menganggap hasil dari Docker Desktop/WSL di terminal lain berlaku otomatis.

```powershell
$repo = (Resolve-Path .).Path
docker context show
docker context inspect (docker context show) --format '{{.Endpoints.docker.Host}}'
docker info --format 'Name={{.Name}} MemTotal={{.MemTotal}} CPUs={{.NCPU}}'
Get-CimInstance Win32_OperatingSystem | Select-Object TotalVisibleMemorySize, FreePhysicalMemory
docker run --rm --mount "type=bind,source=$repo,target=/workspace,readonly" python:3.12-slim python -c "from pathlib import Path; print(Path('/workspace/src/spark_streaming.py').is_file())"
```

Pastikan baris terakhir mencetak `True`; jika gagal, berhenti dan perbaiki
pemilihan context/share akses folder terlebih dahulu. Periksa pemakaian aktual
dengan Task Manager/PowerShell pada Windows dan `docker stats --no-stream`
untuk container; `docker info MemTotal` adalah kapasitas daemon, bukan konsumsi.
Jika terminal juga melihat Linux/WSL, periksa `MemAvailable` dan swap setelah
editor ditutup. Pada snapshot terakhir sebelum penutupan editor, available
Linux sekitar 1.10 GiB dan swap praktis penuh, jadi uji live tidak layak pada
kondisi snapshot itu. Ambang kehati-hatian yang diusulkan untuk mencoba subset
adalah setidaknya 3.35 GiB tersedia pada host Linux/WSL (batas maksimum subset
2,848 MiB ditambah 512 MiB headroom); angka ini hanya guard awal, bukan jaminan
runtime akan muat. Jangan ubah alokasi RAM otomatis.

Jika akses file dan kapasitas sudah memadai, jalankan hanya subset berikut.
Ia tidak menyalakan MongoDB, MySQL master, atau warehouse; simulator tetap
menggunakan 22 perangkat dan interval default 1 detik.

```powershell
$env:DASHBOARD_MODE = "live"
$env:DASHBOARD_KAFKA_GROUP_ID = "manual-check-$([guid]::NewGuid())"
docker compose --env-file .env.example --profile streaming up -d --build mqtt kafka dashboard bridge spark simulator
docker compose --env-file .env.example --profile streaming ps
docker stats --no-stream
docker compose --env-file .env.example --profile streaming logs --tail=100 mqtt kafka bridge spark simulator dashboard
```

Bandingkan record raw yang baru masuk dengan agregat output. Jalankan consumer
setelah simulator mulai; timeout berarti belum ada bukti, bukan hasil kosong
yang lulus.

```powershell
docker compose --env-file .env.example --profile streaming exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic datacenter.telemetry --property print.timestamp=true --max-messages 1 --timeout-ms 30000
docker compose --env-file .env.example --profile streaming exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic datacenter.rack.aggregate --property print.timestamp=true --max-messages 1 --timeout-ms 30000
```

Buka `http://localhost:8501/`, pastikan label `LIVE`, lalu bandingkan rak,
window, inlet/outlet, CPU, dan daya dengan output Kafka. UI dashboard hanya
mempertahankan agregat terbaru per rak/window. Keberhasilan koneksi/record
harus dicatat terpisah dari kebenaran hasil Spark; tes unit bukan bukti
perhitungan end-to-end.

Setelah mengambil bukti, hentikan subset tanpa menghapus volume:

```powershell
docker compose --env-file .env.example --profile streaming stop mqtt kafka dashboard bridge spark simulator
Remove-Item Env:DASHBOARD_MODE
Remove-Item Env:DASHBOARD_KAFKA_GROUP_ID
```

Jangan gunakan `docker compose down -v`. Tidak ada perintah pada runbook ini
yang sudah dijalankan sebagai uji live; pipeline tetap belum terverifikasi.

## Uji bertahap dengan resource aktual — 2026-12-06

### Context dan hasil tahap yang benar-benar dijalankan

Docker context aktif `default`, endpoint `unix:///var/run/docker.sock`, Engine
`docker-desktop`, memori Engine 3,918,151,680 byte, 12 CPU. Ini bukan jaminan
bahwa terminal Windows lain menggunakan daemon yang sama.

| Tahap/perintah | Hasil aktual |
|---|---|
| `docker compose --env-file .env.example --profile streaming up -d mqtt` | Mosquitto `healthy`; pemakaian snapshot 4.164 MiB/64 MiB. Compose membuat volume baru `pid-c-5a_mosquitto_data`; volume tidak dihapus. |
| `docker compose --env-file .env.example --profile streaming up -d kafka`, lalu tunggu healthcheck | Kafka 3.9.1 `healthy`; heap maksimum 384 MiB. Pemakaian naik dari 260.2 MiB saat startup menjadi 435 MiB/640 MiB. |
| `docker compose --env-file .env.example --profile streaming up -d bridge` | Bridge berjalan; snapshot pemakaian 24.99 MiB/128 MiB. |
| `docker compose --env-file .env.example --profile streaming build spark` | Berhasil membangun ulang `pid-c-5a-pipeline:local` setelah perbaikan reducer dan kontrol simulasi. Layer Java/dependencies memakai cache. |
| `docker run --rm --entrypoint python pid-c-5a-pipeline:local -c "import pyspark, paho.mqtt.client, kafka; from src.streaming_processor import StreamingProcessor; from src.simulator import SimulatorConfig, is_device_suppressed; assert is_device_suppressed('SRV-R1-01', 120, SimulatorConfig(controlled_missing_device_id='SRV-R1-01', controlled_missing_start_seconds=120, controlled_missing_duration_seconds=150)); print('PySpark', pyspark.__version__, 'runtime imports OK')"` | Lulus; PySpark 3.5.0 dan dependency/import termasuk kode terbaru tersedia di image runtime. |
| `docker compose --env-file .env.example --profile streaming run -d --no-deps --name pid-c-5a-simulator-demo -e HOTSPOT_START_SECONDS=60 -e HOTSPOT_DURATION_SECONDS=600 -e HEARTBEAT_MISS_PROBABILITY=0 -e SIMULATOR_SILENCE_DEVICE_ID=SRV-R1-01 -e SIMULATOR_SILENCE_START_SECONDS=300 -e SIMULATOR_SILENCE_DURATION_SECONDS=150 simulator` | Simulator aktual berjalan dari image terbaru; konfigurasi inventory tetap 22 perangkat, interval 1 detik. Hotspot mulai pada detik 60; suppression terkontrol untuk `SRV-R1-01` dijadwalkan mulai detik 300 selama 150 detik. |
| `docker compose --env-file .env.example --profile streaming exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic datacenter.telemetry --property print.timestamp=true --max-messages 22 --timeout-ms 30000` | `Processed a total of 22 messages`. Semua 22 perangkat unik (16 server, 4 PDU, 2 CRAC) terlihat dalam batch timestamp `2026-12-06T11:03:22Z`; `quality_flags` kosong. Contoh aktual: `SRV-R1-01`/`RACK-01`, inlet 21.0 °C, outlet 32.3 °C, CPU 53.47%; `PDU-R1` daya 3.018 kW. Ini membuktikan simulator → MQTT → bridge → raw Kafka, bukan Spark. |
| Dashboard direkreasi dari image terbaru dengan `DASHBOARD_MODE=live`, tanpa dependency service | Healthcheck lulus; image ID `sha256:f0e0f40198f2b953ed824213e97a7f7d54704dbcc52ca6d403e3189114ac4dc7`. `/` menampilkan `MODE LIVE`, pesan “Kafka is reachable, but no output records have been received yet”, dan warehouse belum terintegrasi; tidak ada `MODE DEMO`. Ini bukti koneksi broker/raw-only dan no-fallback, bukan pembacaan output Spark. |

Percobaan pertama `docker compose ... up --build dashboard` gagal dengan
`failed to read dockerfile: open Dockerfile: no such file or directory`.
Pemeriksaan `docker compose config` menunjukkan context `./src` dan
`dashboard/Dockerfile` ada. Build ulang dengan file Compose eksplisit
(`-f docker-compose.yml`) berhasil; alasan internal kegagalan pertama tidak
teridentifikasi lebih jauh.

### Keputusan berhenti sebelum Spark

Pemakaian aktual ketika MQTT, Kafka, bridge, simulator, dan dashboard aktif:

| Snapshot | Aktual |
|---|---:|
| Kafka | 435 MiB / 640 MiB |
| Bridge | 24.99 MiB / 128 MiB |
| Simulator | 19.54 MiB / 96 MiB |
| MQTT | 4.34 MiB / 64 MiB |
| Dashboard live | 53.31 MiB / 384 MiB |
| Linux `MemAvailable` | 715,756 kB (sekitar 699 MiB) |
| Linux swap bebas | 0 kB |
| Cgroup `memory.current` | 2,884,362,240 byte; `memory.max` tidak dibatasi |
| Cgroup OOM events | 0 `oom`, 0 `oom_kill` pada saat diperiksa |

Perangkat Spark belum dijalankan. `spark` mengatur driver Java 768 MiB dan batas
container 1536 MiB; available aktual saat itu kurang dari heap driver dan swap
praktis penuh. Menambahkan JVM berisiko menekan/kehabisan RAM lingkungan
bersama, jadi saya menghentikan penambahan service sebelum startup Spark.
Ini keputusan berdasarkan headroom dan swap yang terukur, bukan semata jumlah
batas Compose. Tidak ada log kegagalan Spark karena startup Spark tidak dicoba.

Setelah simulator, bridge, Kafka, dan MQTT yang dibuat untuk uji dihentikan
dengan `docker stop`/`docker compose stop` (tanpa `down -v`), tersisa dashboard
`LIVE` yang healthy, `MemAvailable` 1,226,036 kB, swap bebas 12 kB. Raw Kafka
dan MQTT volumes dipertahankan. Tidak ada database yang dinyalakan.

### Status pembuktian

- **Terbukti:** image pipeline terbaru memuat PySpark/dependency dan kode
  reducer; 5 tes simulator termasuk kontrol suppression lulus pada image
  runtime; inventory simulator tetap 22;
  batch aktual 22 perangkat mengalir sampai raw Kafka; dashboard memakai
  image terbaru, terhubung ke broker dan tidak fallback ke demo.
- **Belum terbukti:** Spark runtime menghasilkan agregat 1/5 menit, alert,
  heartbeat, atau PUE; dashboard membaca output Spark; kesamaan nilai dashboard
  dengan output Kafka; refresh terhadap output baru; hotspot/heartbeat aktual.
  Tidak ada alert palsu yang ditulis ke Kafka.
- **Periode:** reducer mengirim snapshot kumulatif saat window masih berjalan.
  Record output memiliki `window_start`/`window_end`; belum ada watermark yang
  mengunci window terhadap late data. Perlakukan `window_end` yang sudah lewat
  sebagai batas waktu terlampaui, bukan bukti exactly-once/finalisasi. PUE juga
  merupakan snapshot periode berjalan sampai data periode tiba.
- **Dashboard:** tabel live menampilkan `observed_at` yang berasal dari
  `updated_at`, bukan batas window. Untuk demonstrasi yang jujur, cocokkan
  record berdasarkan rack + `window_minutes` + `updated_at`; lihat
  `window_start`/`window_end` di Kafka dan sebut status periodenya. Histori
  warehouse tetap kosong/tidak terintegrasi.

### Langkah manual setelah editor/agent ditutup

Gunakan terminal yang dapat mengakses folder repository dan Docker Desktop
daemon yang sama. Jangan menganggap Windows PowerShell, WSL, dan Dev Container
memakai path/daemon yang sama. Dari PowerShell, set `$repo` ke path Windows
hasil `Resolve-Path` yang benar; dari WSL, gunakan path Linux repository yang
benar. Verifikasi Docker context dan akses bind mount **sebelum** Compose:

```powershell
docker context show
docker context inspect (docker context show) --format '{{.Endpoints.docker.Host}}'
docker info --format 'Name={{.Name}} MemTotal={{.MemTotal}} CPUs={{.NCPU}}'
Get-CimInstance Win32_OperatingSystem | Select-Object TotalVisibleMemorySize, FreePhysicalMemory
$repo = (Resolve-Path '<path-ke-repo-kelompok>').Path
docker run --rm --mount "type=bind,source=$repo,target=/workspace,readonly" python:3.12-slim python -c "from pathlib import Path; print(Path('/workspace/src/spark_streaming.py').is_file())"
```

Jika bind mount tidak mencetak `True`, berhenti dan betulkan akses filesystem
atau context terlebih dahulu. Pada WSL, periksa juga `free -h` dan
`/proc/meminfo`; lanjut hanya jika ada headroom nyata dan swap tidak penuh.
Ambang konservatif yang diusulkan sebelum menyalakan subset adalah sedikitnya
2 GiB `MemAvailable` dan swap tidak mendekati penuh; ini bukan jaminan
keberhasilan.

Dari root repository, start bertahap dan ukur `docker stats --no-stream`,
`MemAvailable`, serta swap selepas tiap tahap. Jalankan tahap berikutnya hanya
jika penggunaan aktual tetap stabil:

```powershell
$env:DASHBOARD_MODE = "live"
$env:DASHBOARD_KAFKA_GROUP_ID = "pid-live-demo"
$env:SIMULATOR_INTERVAL_SECONDS = "1.0"
$env:HOTSPOT_START_SECONDS = "60"
$env:HOTSPOT_DURATION_SECONDS = "600"
$env:HEARTBEAT_MISS_PROBABILITY = "0"
$env:SIMULATOR_SILENCE_DEVICE_ID = "SRV-R1-01"
$env:SIMULATOR_SILENCE_START_SECONDS = "300"
$env:SIMULATOR_SILENCE_DURATION_SECONDS = "150"
docker compose --env-file .env.example -f docker-compose.yml build spark dashboard
docker compose --env-file .env.example -f docker-compose.yml --profile streaming up -d mqtt
docker stats --no-stream
docker compose --env-file .env.example -f docker-compose.yml --profile streaming up -d kafka
docker compose --env-file .env.example -f docker-compose.yml --profile streaming ps kafka
docker stats --no-stream
docker compose --env-file .env.example -f docker-compose.yml --profile streaming up -d bridge
docker stats --no-stream
docker compose --env-file .env.example -f docker-compose.yml --profile streaming up -d spark
docker compose --env-file .env.example -f docker-compose.yml --profile streaming logs --tail=100 spark
docker stats --no-stream
docker compose --env-file .env.example -f docker-compose.yml --profile streaming up -d dashboard
docker compose --env-file .env.example -f docker-compose.yml --profile streaming up -d simulator
docker compose --env-file .env.example -f docker-compose.yml --profile streaming ps
docker stats --no-stream
```

Hotspot mulai setelah 60 detik; heartbeat untuk satu server dihentikan selama
150 detik mulai detik 300, sehingga alert semestinya active setelah ambang
lebih dari 120 detik dan recovered ketika publikasi dilanjutkan. Periksa log
`injection_report` untuk memastikan suppression terjadwal; jangan publish
alert buatan.

Untuk pembuktian output, baca `datacenter.rack.aggregate`, `datacenter.alert`,
dan `datacenter.pue` dengan `kafka-console-consumer.sh` dari broker; cocokkan
record berdasarkan rack/window/update time dengan tabel dashboard. Tunggu
setidaknya satu periode window yang batas akhirnya sudah dilewati dan catat
bahwa ketiadaan watermark berarti window masih dapat dikoreksi oleh late data.
PUE hour/day dalam sesi singkat adalah snapshot periode berjalan, bukan periode
sehari/jam yang selesai.

Jika RAM turun tajam, swap menipis, OOM event bertambah, atau Spark restart,
hentikan hanya service proyek yang baru dijalankan memakai `docker compose
stop ...`; jangan gunakan `down -v`. Status dashboard live/raw test ini tidak
mengubah fakta bahwa startup Spark belum dicoba pada snapshot resource di atas.

## Verifikasi LIVE setelah ETL/runtime — 2026-12-07

Bagian ini adalah pemeriksaan yang lebih baru; catatan 2026-12-06 di atas tetap
dipertahankan sebagai snapshot historis sebelum Spark/full stack dijalankan.
Pemeriksaan baru dilakukan pada Docker Engine workspace, bukan komputer Windows
target 8 GB.

| Pemeriksaan | Hasil |
|---|---|
| Full Compose runtime | MQTT, Kafka, MongoDB, MySQL master, MySQL warehouse, raw-storage, bridge, simulator, Spark, Airflow, dan dashboard berjalan bersama. Healthcheck Kafka, MongoDB, MySQL, warehouse, Airflow, dan dashboard lulus; `master-init` selesai dengan exit code 0. DAG Airflow sedang paused setelah ETL manual berhasil. |
| `docker compose config -q` | Lulus. |
| `docker compose build dashboard`; `docker compose up -d --no-deps --force-recreate dashboard` | Image terbaru berhasil dibangun dan dashboard dimulai ulang tanpa menghentikan dependency/service lain. |
| `/healthz` dan container health | HTTP `ok`; status container `healthy`. |
| Unit test dashboard | 18 tes lulus, termasuk event hotspot aktif/pulih 24 jam, replay alert/PUE saat provider baru dibuat, PUE LIVE, dan halaman tanpa demo fallback. |
| Tes pipeline | 57 tes lulus, termasuk ETL dan Spark reducer/rules; `pytest` dipasang di container validasi disposable karena image pipeline tidak menyertakannya. |
| `datacenter.rack.aggregate` | Record aktual memuat `window_minutes` 1 dan 5; contoh terbaru pada `2026-12-07T02:02:59Z`. |
| `datacenter.alert` | 13 record hotspot aktif/pulih tersedia. Dashboard yang baru dimulai ulang menampilkan event-event 24 jam; hotspot aktif saat ini kosong karena record terakhir yang diterima adalah `recovered`. |
| `datacenter.pue` | Record aktual hourly/day tersedia. Record harian terbaru pada `2026-12-07T02:02:49Z` memberi PUE `4.084697`; dashboard menampilkan `4.08`. |
| Warehouse | Dashboard menampilkan tren PUE harian dari fakta ETL untuk tanggal yang tersedia (2026-12-01 sampai 2026-12-06) serta ringkasan alert. |
| `git diff --check` | Lulus setelah perubahan. |

Dashboard memisahkan consumer agregat (mulai dari offset terbaru) dari consumer
alert/PUE (membaca ulang topic tanpa commit offset). Ini menghindari pemutaran
ulang backlog besar agregat dan membuat event hotspot dapat direkonstruksi saat
dashboard dimulai ulang. Riwayat yang ditampilkan dibatasi 24 jam. Consumer
riwayat memproses maksimal 5.000 record per request; backlog lebih besar
tertangkap bertahap pada refresh halaman.

Hasil ini membuktikan output Spark aktual sampai ke dashboard dan PUE harian
warehouse ditampilkan. Belum dibuktikan pada runtime ini: heartbeat terkontrol
melewati ambang dua menit, exactly-once/late-data, pemulihan Spark checkpoint,
dan kompatibilitas/performa pada Windows/Docker Desktop RAM 8 GB. Grafik
historis CPU/suhu/daya tetap kosong karena telemetri historis belum dimodelkan
di warehouse.

### Uji komputer target Windows/Docker Desktop 8 GB

Jalankan dari PowerShell di root repository setelah `.env` lokal tersedia.
Perintah ini tidak menghapus volume:

```powershell
docker context show
docker info --format 'MemTotal={{.MemTotal}} CPUs={{.NCPU}}'
docker compose config -q
docker compose up -d --build
docker compose ps
docker stats --no-stream
curl.exe -fsS http://localhost:8501/healthz
```

Catat apakah semua service inti berstatus `healthy`/`running`, pemakaian memori,
dan hasil `healthz`. Kirim output yang sudah disamarkan dari informasi sensitif
untuk menutup validasi target; jangan jalankan `docker compose down -v`.
