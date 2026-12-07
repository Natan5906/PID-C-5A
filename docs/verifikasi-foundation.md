# Verifikasi Foundation — Tiket 01

- **Tanggal:** 2026-11-30 (UTC)
- **Cakupan:** identitas commit dan repository, konfigurasi Compose, uji
  jaringan antarlayanan, persistence volume, dan kapasitas environment.
- **Batas:** hanya layanan infrastruktur yang saat ini ada di Compose; bukan
  verifikasi core stack atau pipeline aplikasi end-to-end.

> **Pemisahan hasil:** bagian sebelum “Uji baru pada repository kelompok”
> mencatat verifikasi historis terhadap Compose sumber `pid-c-01`, yang saat
> itu memakai PostgreSQL sebagai warehouse. Hasil tersebut bukan bukti untuk
> konfigurasi MySQL warehouse yang sekarang.

## Identitas commit dan repository

Perintah:

```sh
git show -s --format='commit=%H%nauthor=%an <%ae>%ncommitter=%cn <%ce>%nsubject=%s' 5e55350
```

Hasil:

- Commit: `5e5535072c3b5f7cedef2f84179514a1f98b5903`
- Author: `Reinhad MP Simamora <reinhadds@student.ub.ac.id>`
- Committer: `Reinhad MP Simamora <reinhadds@student.ub.ac.id>`
- Email tersimpan sebagai alamat biasa, bukan teks tautan Markdown.
- Riwayat commit tidak diubah.

Perintah pemeriksaan repository: `git rev-parse --show-toplevel`,
`git branch --show-current`, dan `git remote -v` dengan kredensial URL
disamarkan sebelum ditampilkan.

Hasil: root Git adalah `/workspaces/ai-driven-coding`, branch `main`, dengan
remote `origin` menuju `https://github.com/abazh/ai-driven-coding.git`.
Dengan demikian `PID-C-01` berada di dalam repository framework latihan, bukan
repository kelompok yang terpisah. Tidak ada push atau merge.

## Konfigurasi dan kapasitas

Perintah:

```sh
cd PID-C-01
docker compose --env-file .env.example config -q
```

Hasil: berhasil dengan exit code 0 pada awal dan akhir verifikasi. File lokal
`.env` tidak ada; pengujian memakai nilai contoh dari `.env.example`.

Sebelum startup, Docker melaporkan 12 CPU dan memori total
`3918147584` byte (sekitar 3.65 GiB). `free -h` melaporkan sekitar 1.5 GiB
available serta 436 MiB swap terpakai. Batas memori yang dikonfigurasi untuk
kelima layanan berjumlah 2112 MiB (sekitar 2.06 GiB), belum termasuk aplikasi
klien sementara atau kebutuhan host.

**Keputusan pengujian:** tidak menjalankan kelima layanan bersamaan. Memori
available lebih kecil daripada jumlah batas layanan, kapasitas Docker bukan
8 GB, dan swap telah terpakai. Sebagai gantinya, setiap layanan dinyalakan,
diuji, direstart, lalu dihentikan sebelum layanan berikutnya.

Snapshot memori saat tiap layanan berjalan sendiri:

| Layanan | Pemakaian saat diukur / batas Compose |
|---|---:|
| Mosquitto | 3.246 MiB / 64 MiB |
| Kafka | 385.5 MiB / 640 MiB |
| MongoDB | 197.3 MiB / 384 MiB |
| MySQL | 473.9 MiB / 640 MiB |
| PostgreSQL warehouse | 21.43 MiB / 384 MiB |

Angka tersebut adalah snapshot layanan, bukan hasil beban puncak gabungan.
Setelah pengujian, Docker masih melaporkan sekitar 1.5 GiB available dan
613 MiB swap terpakai. Uji gabungan berpotensi menekan resource; jangan
menyimpulkan kelayakan startup pada Windows/Docker Desktop RAM 8 GB dari
environment ini.

## Jaringan Compose dan persistence

Network yang digunakan adalah `pid-c-01_pid` (driver `bridge`). Client uji
sementara bergabung langsung ke network tersebut dengan `docker run --rm
--network pid-c-01_pid`, lalu mengakses DNS service dan port internal. Semua
client menggunakan image yang sudah tersedia lokal; tidak ada layanan
aplikasi anggota yang dibuat.

- ID unik uji: `a868894de6d4`
- Marker: `PIDC01_FOUNDATION_PERSIST_a868894de6d4`

Semua perintah restart memakai:

```sh
docker compose --env-file .env.example restart <service>
docker compose --env-file .env.example up -d --wait --wait-timeout 120 <service>
```

Perintah startup aktual memakai service masing-masing secara terpisah:

```sh
docker compose --env-file .env.example up -d --wait --wait-timeout 90 mqtt
docker compose --env-file .env.example up -d --wait --wait-timeout 120 kafka
docker compose --env-file .env.example up -d --wait --wait-timeout 120 mongodb
docker compose --env-file .env.example up -d --wait --wait-timeout 120 mysql
docker compose --env-file .env.example up -d --wait --wait-timeout 120 warehouse
```

Setelah setiap uji, service yang sama dihentikan dengan
`docker compose --env-file .env.example stop <service>`. Restart hanya
menjalankan ulang container dan tidak menghapus volume. Hasil tiap layanan:

| Layanan | Akses melalui DNS service dan port internal | Bukti setelah restart |
|---|---|---|
| MQTT | `mqtt:1883`; publish QoS 1 berhasil | Retained message dibaca kembali dengan marker yang sama |
| Kafka | `kafka:29092`; permintaan metadata/topic berhasil | Record pada topic uji dibaca kembali |
| MongoDB | `mongodb:27017`; `ping` dan insert berhasil | Dokumen pada collection uji ditemukan dengan marker yang sama |
| MySQL | `mysql:3306`; query SQL berhasil | Baris pada tabel uji ditemukan kembali |
| PostgreSQL | `warehouse:5432`; query SQL berhasil | Baris pada tabel uji ditemukan kembali |

Contoh perintah MQTT yang dijalankan:

```sh
docker run --rm --network pid-c-01_pid --entrypoint mosquitto_pub eclipse-mosquitto:2.0.21 -h mqtt -p 1883 -q 1 -r -t foundation/verify/a868894de6d4 -m PIDC01_FOUNDATION_PERSIST_a868894de6d4
docker run --rm --network pid-c-01_pid --entrypoint mosquitto_sub eclipse-mosquitto:2.0.21 -h mqtt -p 1883 -C 1 -W 10 -t foundation/verify/a868894de6d4
```

Subscriber mengeluarkan marker setelah restart. Perintah MQTT pertama
dijalankan sebelum restart, perintah kedua sesudahnya.

Contoh perintah Kafka yang dijalankan:

```sh
docker run --rm --network pid-c-01_pid --env 'KAFKA_HEAP_OPTS=-Xms32M -Xmx128M' --entrypoint /opt/kafka/bin/kafka-topics.sh apache/kafka:3.9.1 --bootstrap-server kafka:29092 --list
docker run --rm --network pid-c-01_pid --env 'KAFKA_HEAP_OPTS=-Xms32M -Xmx128M' --entrypoint /opt/kafka/bin/kafka-topics.sh apache/kafka:3.9.1 --bootstrap-server kafka:29092 --create --topic foundation-verify-a868894de6d4 --partitions 1 --replication-factor 1
printf '%s\n' 'PIDC01_FOUNDATION_PERSIST_a868894de6d4' | docker run --rm -i --network pid-c-01_pid --env 'KAFKA_HEAP_OPTS=-Xms32M -Xmx128M' --entrypoint /opt/kafka/bin/kafka-console-producer.sh apache/kafka:3.9.1 --bootstrap-server kafka:29092 --topic foundation-verify-a868894de6d4 --producer-property acks=all
docker run --rm --network pid-c-01_pid --env 'KAFKA_HEAP_OPTS=-Xms32M -Xmx128M' --entrypoint /opt/kafka/bin/kafka-console-consumer.sh apache/kafka:3.9.1 --bootstrap-server kafka:29092 --topic foundation-verify-a868894de6d4 --from-beginning --max-messages 1 --timeout-ms 20000
```

Consumer menghasilkan satu pesan dan marker cocok setelah restart.

Perintah MongoDB dijalankan melalui image client pada network Compose:

```sh
docker run --rm --network pid-c-01_pid --entrypoint mongosh mongo:8.0.4 --quiet --host mongodb --port 27017 --username pid_root --password replace-with-a-local-password --authenticationDatabase admin --eval "db.getSiblingDB('pid_raw').getCollection('foundation_verify_a868894de6d4').insertOne({_id:'PIDC01_FOUNDATION_PERSIST_a868894de6d4',marker:'PIDC01_FOUNDATION_PERSIST_a868894de6d4'})"
docker run --rm --network pid-c-01_pid --entrypoint mongosh mongo:8.0.4 --quiet --host mongodb --port 27017 --username pid_root --password replace-with-a-local-password --authenticationDatabase admin --eval "const d=db.getSiblingDB('pid_raw').getCollection('foundation_verify_a868894de6d4').findOne({_id:'PIDC01_FOUNDATION_PERSIST_a868894de6d4'}); if (!d || d.marker !== 'PIDC01_FOUNDATION_PERSIST_a868894de6d4') quit(2); print(d.marker)"
```

Perintah MySQL dan PostgreSQL membuat tabel baru bernama
`foundation_verify_a868894de6d4`, masing-masing di database
`pid_master` dan `pid_warehouse`:

```sh
docker run --rm --network pid-c-01_pid --env MYSQL_PWD=replace-with-a-local-password --entrypoint mysql mysql:8.4.4 --protocol=TCP --host=mysql --port=3306 --user=pid_app --get-server-public-key --database=pid_master --batch --skip-column-names --execute="CREATE TABLE foundation_verify_a868894de6d4 (id VARCHAR(80) PRIMARY KEY, marker VARCHAR(80) NOT NULL); INSERT INTO foundation_verify_a868894de6d4 (id, marker) VALUES ('PIDC01_FOUNDATION_PERSIST_a868894de6d4', 'PIDC01_FOUNDATION_PERSIST_a868894de6d4'); SELECT marker FROM foundation_verify_a868894de6d4 WHERE id='PIDC01_FOUNDATION_PERSIST_a868894de6d4'"
docker run --rm --network pid-c-01_pid --env PGPASSWORD=replace-with-a-local-password --entrypoint psql postgres:17.4-alpine --host=warehouse --port=5432 --username=pid_warehouse_app --dbname=pid_warehouse --no-psqlrc --quiet --tuples-only --no-align --set=ON_ERROR_STOP=1 --command="CREATE TABLE foundation_verify_a868894de6d4 (id TEXT PRIMARY KEY, marker TEXT NOT NULL); INSERT INTO foundation_verify_a868894de6d4 (id, marker) VALUES ('PIDC01_FOUNDATION_PERSIST_a868894de6d4', 'PIDC01_FOUNDATION_PERSIST_a868894de6d4'); SELECT marker FROM foundation_verify_a868894de6d4 WHERE id='PIDC01_FOUNDATION_PERSIST_a868894de6d4'"
```

Setelah restart, perintah berikut masing-masing mengembalikan marker yang
sama:

```sh
docker run --rm --network pid-c-01_pid --env MYSQL_PWD=replace-with-a-local-password --entrypoint mysql mysql:8.4.4 --protocol=TCP --host=mysql --port=3306 --user=pid_app --get-server-public-key --database=pid_master --batch --skip-column-names --execute="SELECT marker FROM foundation_verify_a868894de6d4 WHERE id='PIDC01_FOUNDATION_PERSIST_a868894de6d4'"
docker run --rm --network pid-c-01_pid --env PGPASSWORD=replace-with-a-local-password --entrypoint psql postgres:17.4-alpine --host=warehouse --port=5432 --username=pid_warehouse_app --dbname=pid_warehouse --no-psqlrc --quiet --tuples-only --no-align --set=ON_ERROR_STOP=1 --command="SELECT marker FROM foundation_verify_a868894de6d4 WHERE id='PIDC01_FOUNDATION_PERSIST_a868894de6d4'"
```

Seluruh startup dan restart individual lulus healthcheck. Container dihentikan
setelah pengujian; pada pemeriksaan akhir semua lima container berstatus
`Exited`. Network Compose tetap ada tanpa container terpasang.

## Data dan volume yang dipertahankan

Tidak ada volume atau data yang dihapus. Marker hanya ditulis ke topic,
collection, dan tabel baru dengan ID unik; objek uji tersebut sengaja
ditinggalkan untuk menjaga bukti persistence. Volume lama
`pid-c-01_kafka_data` juga tetap ada dan tidak disentuh; Compose saat ini
menggunakan `pid-c-01_kafka_storage` untuk Kafka. Tidak ada `docker compose
down -v` yang dijalankan.

## Keterbatasan dan kesimpulan

- Ini membuktikan koneksi protokol melalui nama service/port internal dan
  persistence restart untuk lima layanan infrastruktur pada Docker Engine
  yang tersedia.
- Seluruh layanan diuji satu per satu, bukan dalam startup gabungan.
- Pengujian bukan pada komputer Windows/Docker Desktop RAM 8 GB.
- Simulator, bridge MQTT-Kafka, Spark, Airflow/ETL, dashboard, kontrak payload,
  dan pipeline end-to-end belum tersedia atau belum dikonfirmasi; tidak
  termasuk pengujian ini.
- Belum ada bukti skala minimum, backfill tujuh hari, penanganan data kotor,
  atau reprodusibilitas core stack lengkap.

Jadi, persistence dan jaringan Compose untuk foundation terverifikasi secara
individual, tetapi penerimaan Tiket 01 untuk stack gabungan dan rubrik core
stack tetap belum terpenuhi.

## Uji baru pada repository kelompok

- **Repository:** `https://github.com/Natan5906/PID-C-5A`
- **Lokasi clone:** `PID-C-01/repo-kelompok`
- **Branch kerja:** `foundation-reinhad`
- **Base:** `39a4860`
- **Import history:** commit grup `d3cb648` berasal dari split subfolder
  commit `5e55350`; author/committer tetap Reinhad MP Simamora
  `<reinhadds@student.ub.ac.id>`. Source repository framework tidak ditulis
  ulang.

Compose project name diubah menjadi `pid-c-5a` agar service dan volume pada
repository kelompok terpisah dari resource `pid-c-01` yang sudah ada. MySQL
master tetap menggunakan service `mysql`, database `pid_master`, host port
3307, dan volume `pid-c-5a_mysql_data`. Warehouse sekarang service MySQL
terpisah bernama `warehouse`, database `pid_warehouse`, host port 3308, port
internal 3306, dan volume baru `pid-c-5a_warehouse_mysql_data`.

Validasi konfigurasi:

```sh
docker compose --env-file .env.example config -q
docker compose --env-file .env.example config --format json
```

Hasil: kedua perintah berhasil. Konfigurasi ter-render menunjukkan project
`pid-c-5a`; `mysql` dan `warehouse` memakai `mysql:8.4.4`, dengan pemetaan
`3307 -> 3306` dan `3308 -> 3306`, serta volume yang berbeda. Tidak ada service
PostgreSQL pada konfigurasi baru.

Resource sebelum uji: Docker Engine 12 CPU dan 3.65 GiB total; sekitar 1.6 GiB
available dan 611 MiB swap terpakai. Karena setiap MySQL dibatasi 640 MiB dan
dua instance saja berpotensi memakai hampir seluruh kapasitas yang tersedia,
service diuji bergantian, bukan bersamaan.

### Uji master data MySQL

Startup:

```sh
docker compose --env-file .env.example up -d --wait --wait-timeout 120 mysql
```

Hasil: container `pid-c-5a-mysql-1` healthy; snapshot pemakaian
469.7 MiB / 640 MiB.

Client eksternal pada network Compose mengakses service DNS `mysql:3306`,
membuat tabel terisolasi, dan membaca kembali marker setelah restart:

```sh
docker run --rm --network pid-c-5a_pid --env MYSQL_PWD=replace-with-a-local-password --entrypoint mysql mysql:8.4.4 --protocol=TCP --host=mysql --port=3306 --user=pid_app --get-server-public-key --database=pid_master --batch --skip-column-names --execute="SELECT DATABASE(); CREATE TABLE foundation_verify_group_cd0c7ee98bf3 (id VARCHAR(80) PRIMARY KEY, marker VARCHAR(80) NOT NULL); INSERT INTO foundation_verify_group_cd0c7ee98bf3 (id, marker) VALUES ('PIDC5A_FOUNDATION_cd0c7ee98bf3', 'PIDC5A_FOUNDATION_cd0c7ee98bf3'); SELECT marker FROM foundation_verify_group_cd0c7ee98bf3 WHERE id='PIDC5A_FOUNDATION_cd0c7ee98bf3'"
docker compose --env-file .env.example restart mysql
docker compose --env-file .env.example up -d --wait --wait-timeout 120 mysql
docker run --rm --network pid-c-5a_pid --env MYSQL_PWD=replace-with-a-local-password --entrypoint mysql mysql:8.4.4 --protocol=TCP --host=mysql --port=3306 --user=pid_app --get-server-public-key --database=pid_master --batch --skip-column-names --execute="SELECT marker FROM foundation_verify_group_cd0c7ee98bf3 WHERE id='PIDC5A_FOUNDATION_cd0c7ee98bf3'"
docker compose --env-file .env.example stop mysql
```

Hasil: database yang dilaporkan `pid_master`; marker
`PIDC5A_FOUNDATION_cd0c7ee98bf3` berhasil dibaca kembali setelah restart.
Container dihentikan setelah uji.

### Uji MySQL warehouse

Startup:

```sh
docker compose --env-file .env.example up -d --wait --wait-timeout 120 warehouse
```

Hasil: container `pid-c-5a-warehouse-1` healthy; snapshot pemakaian
437.4 MiB / 640 MiB.

Client eksternal mengakses `warehouse:3306` dengan user dan database warehouse
yang berbeda dari master data:

```sh
docker run --rm --network pid-c-5a_pid --env MYSQL_PWD=replace-with-a-warehouse-user-password --entrypoint mysql mysql:8.4.4 --protocol=TCP --host=warehouse --port=3306 --user=pid_warehouse_app --get-server-public-key --database=pid_warehouse --batch --skip-column-names --execute="SELECT DATABASE(); CREATE TABLE foundation_verify_group_cd0c7ee98bf3 (id VARCHAR(80) PRIMARY KEY, marker VARCHAR(80) NOT NULL); INSERT INTO foundation_verify_group_cd0c7ee98bf3 (id, marker) VALUES ('PIDC5A_WAREHOUSE_cd0c7ee98bf3', 'PIDC5A_WAREHOUSE_cd0c7ee98bf3'); SELECT marker FROM foundation_verify_group_cd0c7ee98bf3 WHERE id='PIDC5A_WAREHOUSE_cd0c7ee98bf3'"
docker compose --env-file .env.example restart warehouse
docker compose --env-file .env.example up -d --wait --wait-timeout 120 warehouse
docker run --rm --network pid-c-5a_pid --env MYSQL_PWD=replace-with-a-warehouse-user-password --entrypoint mysql mysql:8.4.4 --protocol=TCP --host=warehouse --port=3306 --user=pid_warehouse_app --get-server-public-key --database=pid_warehouse --batch --skip-column-names --execute="SELECT marker FROM foundation_verify_group_cd0c7ee98bf3 WHERE id='PIDC5A_WAREHOUSE_cd0c7ee98bf3'"
docker compose --env-file .env.example stop warehouse
```

Hasil: database yang dilaporkan `pid_warehouse`; marker
`PIDC5A_WAREHOUSE_cd0c7ee98bf3` berhasil dibaca kembali setelah restart.
Container dihentikan setelah uji.

Volume PostgreSQL lama `pid-c-01_warehouse_data` diperiksa sebelum dan
sesudah uji, dan tetap ada. Konfigurasi repository kelompok tidak memasangnya;
uji baru menggunakan volume terpisah `pid-c-5a_warehouse_mysql_data`. Tidak ada
volume atau data lama yang dihapus. Marker kedua uji baru sengaja dibiarkan pada
volume baru masing-masing.

**Batas hasil baru:** hanya konfigurasi dan persistence dua service MySQL
diverifikasi pada repository kelompok. Startup gabungan, Windows/Docker
Desktop RAM 8 GB, Spark, Airflow, dashboard, dan pipeline end-to-end belum
diuji. Semua container baru berstatus `Exited` setelah uji.

## Tindak lanjut review branch

- Istilah `dirty data` pada bagian historis disesuaikan menjadi `data kotor`,
  sesuai bahasa domain di `CONTEXT.md`.
- Healthcheck MySQL yang sama digunakan bersama melalui YAML anchor
  `mysql-healthcheck`.
- Setelah perubahan tersebut, `docker compose --env-file .env.example
  config -q` dan pemeriksaan konfigurasi JSON berhasil. Kedua service juga
  dijalankan bergantian dengan `docker compose up -d --wait`: `mysql` healthy
  pada host port 3307 dan `warehouse` healthy pada host port 3308. Keduanya
  dihentikan kembali; tidak ada volume yang dihapus.

## Pemeriksaan ulang lokal — 2026-12-02

Perintah dari root repository:

```sh
docker compose --env-file .env.example config -q
docker info --format 'Docker memory total: {{.MemTotal}} bytes; CPUs: {{.NCPU}}'
docker compose --env-file .env.example ps -a
```

Hasil aktual:

- `docker compose ... config -q`: exit code 0.
- Docker Engine melaporkan 3,918,147,584 byte (sekitar 3.65 GiB) dan 12 CPU.
- `docker compose ... ps -a`: hanya container `mysql` dan `warehouse` terlihat,
  keduanya `Exited (0)` sejak dua hari sebelumnya.
- Tidak ada service yang dimulai, direstart, atau dihentikan dalam pemeriksaan
  ini; tidak ada volume/data yang diubah.

Pemeriksaan ini hanya memvalidasi konfigurasi yang tersedia. Kapasitas tersebut
berbeda dari laptop Windows/Docker Desktop RAM 8 GB, dan tidak membuktikan
startup gabungan atau kesiapan seluruh core stack. Spark, Airflow, dashboard
terintegrasi, serta kontrak data downstream masih belum tersedia.
