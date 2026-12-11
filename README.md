# Wiki Pulse Indonesia - Pipeline Batch (FP Big Data Kelompok 8)

Pipeline ETL batch yang **setiap jam** mengambil data pageviews asli dari Wikimedia, menyaring Wikipedia Indonesia, memetakan artikel ke topik, lalu mendeteksi topik yang sedang melonjak.

Struktur dan cara kerjanya mengikuti **Praktikum ETL Batch (Notion asdos)** dan repo `metropolia`: Docker Compose + Airflow + PySpark + PostgreSQL (staging → fact → mart).

```
dumps.wikimedia.org (file per jam, 35-65 MB, semua wiki)
        │  Airflow DAG wiki_pageviews_hourly (@hourly)
        ▼
unduh_dan_cek_input ─► pyspark_transform ─► upsert_warehouse ─► hitung_lonjakan ─► bersihkan_file_mentah
                            │                      │
                            ▼                      ▼
                 Parquet (data/lake)      PostgreSQL: fact_artikel_hourly,
                 semua artikel idwiki     mart_topik_hourly, mart_lonjakan_hourly, etl_log
```

---

## Isi folder

```
wiki-pulse/
├── README.md                       ← panduan ini
├── wslconfig-contoh.txt            ← contoh pembatas RAM Docker di Windows
└── etl-batch/
    ├── docker-compose.yml          ← semua container (Airflow, PostgreSQL)
    ├── dags/
    │   ├── wiki_pageviews_hourly_dag.py   ← DAG utama, jalan tiap jam
    │   ├── wiki_peta_topik_dag.py         ← bangun ulang peta topik tiap minggu
    │   ├── wiki_histori_forecast_dag.py   ← histori sejak 2020 + forecasting (mingguan)
    │   └── wiki_airflow_util.py           ← antrian Spark (1 job dalam satu waktu)
    ├── scripts/
    │   ├── wiki_common.py           ← pengaturan bersama (lokasi folder, URL, koneksi)
    │   ├── unduh_pageviews.py       ← EXTRACT + cek input
    │   ├── spark_pageviews_etl.py   ← TRANSFORM + LOAD dengan PySpark
    │   ├── bangun_peta_topik.py     ← peta artikel → topik dari kategori Wikipedia
    │   ├── ambil_histori.py         ← EXTRACT histori harian per artikel sejak 2020
    │   ├── spark_histori_etl.py     ← histori per artikel → total per topik per hari
    │   └── spark_forecast.py        ← model Spark MLlib + walk-forward + prediksi 7 hari
    ├── sql/
    │   ├── init_wiki.sql            ← struktur tabel warehouse
    │   ├── upsert_hourly.sql        ← staging → fact & mart (tanpa duplikat)
    │   ├── hitung_lonjakan.sql      ← skor lonjakan per topik
    │   ├── upsert_daily.sql         ← staging → fact_topik_daily
    │   └── upsert_forecast.sql      ← hasil model → mart forecast & evaluasi
    └── data/
        └── reference/topik.json     ← daftar topik, kategori, dan pola judul
```

Folder `data/raw`, `data/lake`, dan `logs` akan dibuat otomatis saat pipeline berjalan.

---

## Langkah pemasangan (Windows + VS Code + Docker Desktop)

### Langkah 0 - Yang harus sudah ada
- **Docker Desktop** sudah terpasang dan pernah menjalankan praktikum asdos.
- **VS Code**.
- **DBeaver** (opsional, untuk mengecek isi database).
- Internet yang tidak memblokir `dumps.wikimedia.org` dan `id.wikipedia.org`. Kalau WiFi kampus memblokir, pakai hotspot HP.

### Langkah 1 - Batasi RAM Docker (penting untuk laptop 6 GB)

Tanpa pembatas, Docker bisa memakan hampir semua RAM sampai Windows macet.

1. Tekan `Win + R`, ketik `%UserProfile%`, lalu Enter. Folder user kamu akan terbuka (misalnya `C:\Users\Sharliz`).
2. Buat file baru bernama **`.wslconfig`** (diawali titik, tanpa `.txt` di belakangnya). Cara paling mudah: buka VS Code → File → New File → simpan di folder tadi dengan nama `.wslconfig`.
3. Isi dengan isi file `wslconfig-contoh.txt`:
   ```
   [wsl2]
   memory=4GB
   processors=2
   swap=2GB
   ```
4. Buka PowerShell, jalankan `wsl --shutdown`, lalu buka lagi Docker Desktop sampai statusnya hijau (Engine running).

### Langkah 2 - Matikan project Docker lain

Project ini memakai port **5433** (PostgreSQL) dan **8081** (Airflow), sama dengan repo `metropolia`. Kalau container metropolia masih menyala, matikan dulu:
```
cd path\ke\metropolia\etl-batch
docker compose down
```
Atau lewat Docker Desktop: tab **Containers** → tombol **Stop** pada project lain.

### Langkah 3 - Buka project di VS Code

1. Ekstrak `wiki-pulse.zip`.
2. VS Code → **File → Open Folder** → pilih folder `wiki-pulse/etl-batch`.
3. Buka `docker-compose.yml`, cari baris `WIKI_USER_AGENT`, lalu ganti `ganti@email.com` dengan email salah satu anggota kelompok. Simpan.
4. Buka terminal: **Terminal → New Terminal**.

### Langkah 4 - Nyalakan semua container

```
docker compose up -d
```
Pertama kali, Docker akan mengunduh image (beberapa menit, tergantung internet). Setelah selesai, cek statusnya:
```
docker compose ps
```
Pastikan `wiki-airflow-webserver`, `wiki-airflow-scheduler`, dan `wiki-target-postgres` berstatus **Up** atau **running**. `wiki-airflow-init` boleh berstatus **Exited (0)**, karena memang hanya jalan sekali.

### Langkah 5 - Jalankan pipeline dari Airflow

1. Buka browser: **http://localhost:8081**, lalu login dengan `admin` / `admin`.
2. Cari DAG **`wiki_pageviews_hourly`**, klik sakelar di sebelah kiri namanya sampai **ON** (biru).
3. Klik tombol **segitiga (Trigger DAG)** di kanan untuk menjalankannya sekarang.
4. Klik nama DAG → tab **Graph**, lalu amati kotak-kotak task berubah warna.

Yang terjadi di run pertama:
- `siapkan_peta_topik` memanggil API Wikipedia untuk membuat peta topik. **Run pertama ini bisa makan beberapa menit**; run berikutnya langsung lewat.
- `unduh_dan_cek_input` mengunduh **3 file per jam terbaru** (sekitar 150 MB total).
- `pyspark_transform` memproses ketiga file tersebut. Lama prosesnya tergantung laptop, perkiraanku beberapa menit.

Setelah itu DAG berjalan otomatis setiap jam dan mengisi jam-jam yang terlewat (sampai 48 jam ke belakang, 3 file per run).

Kalau mau, nyalakan juga DAG **`wiki_peta_topik_mingguan`** supaya peta topik diperbarui tiap minggu.

**Arti warna task:**
| Warna | Arti |
| --- | --- |
| Hijau tua | Sukses |
| Merah muda (skipped) | Tidak ada file baru, jadi task dilewati. **Normal**, bukan error |
| Kuning (up_for_retry) | Gagal sekali, akan dicoba ulang otomatis |
| Merah | Gagal. Klik kotaknya → **Log** untuk melihat penyebabnya |

### Langkah 6 - Cek hasilnya di DBeaver

Buat koneksi PostgreSQL baru:
- Host: `localhost`
- Port: `5433`
- Database: `wiki_warehouse`
- Username: `de_user`
- Password: `password123`

Buka SQL Editor, lalu coba query berikut:
```sql
-- Jam yang sudah diproses + besar datanya (bagus untuk slide "Volume")
SELECT jam_utc + INTERVAL '7 hours' AS jam_wib, baris_total, baris_idwiki, views_idwiki
FROM etl_log ORDER BY jam_utc DESC;

-- Views per topik per jam
SELECT jam_wib, topik, views FROM mart_topik_hourly ORDER BY jam_utc DESC, views DESC;

-- Status lonjakan terbaru
SELECT jam_wib, topik, views, baseline, z_score, rasio, status
FROM mart_lonjakan_hourly ORDER BY jam_utc DESC, z_score DESC NULLS LAST;

-- 20 artikel teratas di jam terakhir
SELECT * FROM v_top_artikel_terbaru LIMIT 20;
```
Status lonjakan akan bernilai `belum_cukup_data` sampai ada minimal 6 jam data pembanding. Itu wajar di awal.

### Langkah 7 - Mematikan

```
docker compose stop     # matikan sementara, data tetap aman
docker compose up -d    # nyalakan lagi, pipeline melanjutkan jam yang terlewat
docker compose down     # matikan dan hapus container (data di database TETAP aman)
```
Jangan pakai `docker compose down -v` kecuali memang mau **menghapus semua isi database**.

---

## Tahap forecasting (DAG `wiki_histori_forecast`)

DAG ini mengambil **histori views harian sejak 1 Januari 2020** untuk semua artikel di peta topik, menjumlahkannya per topik dengan Spark, lalu melatih model **Spark MLlib** untuk memprediksi **7 hari ke depan**.

```
ambil_histori ─► spark_histori_etl ─► upsert_harian ─► spark_forecast ─► simpan_hasil_model
 (Analytics API)   (Spark: per artikel      (fact_topik_daily)  (MLlib: walk-forward     (mart_forecast_daily,
                    → per topik per hari)                         8 minggu + 7 hari)       mart_evaluasi_model, ...)
```

### Cara menjalankan

1. Salin file-file baru ke folder project (timpa yang lama kalau namanya sama):
   - `dags/`: `wiki_histori_forecast_dag.py`, `wiki_airflow_util.py`, `wiki_pageviews_hourly_dag.py`
   - `scripts/`: `ambil_histori.py`, `spark_histori_etl.py`, `spark_forecast.py`, `wiki_common.py`
   - `sql/`: `init_wiki.sql`, `upsert_daily.sql`, `upsert_forecast.sql`
2. Tidak perlu restart Docker. Tunggu sekitar 30 detik sampai DAG baru muncul di Airflow.
3. Nyalakan DAG **`wiki_histori_forecast`** (sakelar ON), lalu klik **▶ Trigger DAG**.
4. **Run pertama lama**, karena task `ambil_histori` memanggil API untuk setiap artikel (sekitar 16 permintaan per detik). Perkiraan sisa waktu tercetak di **Log** task tersebut, misalnya:
   ```
   2,500/21,340 artikel | 1,240,118 baris di penuh-...-00004.tsv.gz | perkiraan sisa 24 menit
   ```
   Kalau laptop mati atau task gagal di tengah jalan, cukup **trigger lagi**. Artikel yang sudah diambil tidak diambil ulang.
5. Setelah `ambil_histori` selesai, Spark mengolah histori (beberapa menit), lalu melatih model. Log task `spark_forecast` akan menampilkan tabel MAPE per topik dan fitur paling berpengaruh. Tabel ini bisa langsung di-screenshot untuk slide.
6. Selanjutnya DAG berjalan otomatis **tiap Senin pukul 01.00 WIB**: menyegarkan 14 hari terakhir, lalu melatih ulang model.

Selama run pertama, DAG per jam tetap berjalan. Job Spark keduanya otomatis **antre bergantian** (pool `spark_pool` berisi 1 slot), jadi RAM laptop tidak meledak.

### Cek hasilnya di DBeaver

```sql
-- Histori harian per topik (bahan training)
SELECT topik, COUNT(*) AS hari, MIN(tanggal), MAX(tanggal), ROUND(AVG(views)) AS rata_harian
FROM fact_topik_daily GROUP BY topik ORDER BY rata_harian DESC;

-- Evaluasi model (MAPE makin kecil makin bagus)
SELECT topik, model, mape, rmse, terbaik
FROM mart_evaluasi_model ORDER BY topik, mape;

-- Prediksi 7 hari ke depan dari model terbaik per topik
SELECT f.tanggal, f.topik, f.model, ROUND(f.prediksi) AS prediksi
FROM mart_forecast_daily f
JOIN mart_evaluasi_model e ON e.topik = f.topik AND e.model = f.model AND e.terbaik
WHERE f.jenis = 'masa_depan'
ORDER BY f.topik, f.tanggal;

-- Fitur paling berpengaruh
SELECT * FROM mart_feature_importance ORDER BY importance DESC;
```

### Penjelasan model (untuk slide dan tanya jawab)

| Model | Cara kerja | Peran |
| --- | --- | --- |
| Seasonal naive | Prediksi = views di hari yang sama minggu lalu | Pembanding (baseline). Model lain harus lebih baik dari ini |
| Linear Regression (MLlib) | Garis lurus dari fitur-fitur | Model sederhana |
| Gradient Boosted Trees (MLlib) | Gabungan banyak pohon keputusan kecil, tiap pohon memperbaiki kesalahan pohon sebelumnya | Model utama |

**Target model:** perubahan log(views) relatif terhadap rata-rata 28 hari terakhir. Skala topik sangat berbeda (topik `semua` jutaan views per hari, `bencana` ratusan), jadi dengan target relatif semua topik bisa dilatih dalam satu model dan model mempelajari **pola**, bukan skala.

**Fitur:** views 7, 14, 21, 28 hari sebelumnya, rata-rata 7 hari, hari dalam seminggu, bulan, akhir pekan, libur nasional, Ramadan, Lebaran, dan topik. Semua lag minimal 7 hari, sehingga 7 hari ke depan bisa diprediksi sekaligus.

**Evaluasi walk-forward:** model diuji 8 kali. Setiap kali, model dilatih hanya dengan data **sebelum** minggu uji, lalu diuji pada minggu itu. Cara ini meniru pemakaian nyata (memprediksi masa depan yang belum diketahui) dan menghindari kebocoran data.

**Catatan:** tanggal Lebaran 2026-2027 di `spark_forecast.py` masih perkiraan, karena belum ada penetapan resmi. Silakan disesuaikan kalau sudah ada tanggal resminya.

---

## Dashboard Streamlit (localhost:8501)

Dashboard hanya membaca tabel di PostgreSQL, jadi tidak membebani Spark. Isinya dua halaman:

- **Pantauan per jam**: artikel yang paling banyak dibaca jam ini, suasana tiap topik (Heboh, Ramai, Tenang, Sepi), grafik 48 jam, 10 artikel teratas, dan volume data yang diolah Spark.
- **Perkiraan 7 hari**: perkiraan pembaca harian per topik, grafik histori + tebakan model saat diuji + perkiraan ke depan, rapor MAPE ketiga model, dan fitur yang paling berpengaruh.

### Cara memasang

1. Salin folder `etl-batch/dashboard` dari zip ke folder `etl-batch` di laptopmu. **Jangan timpa `docker-compose.yml` milikmu** (di situ ada emailmu).
2. Buka `docker-compose.yml` di VS Code. Salin isi `dashboard/TEMPEL-KE-DOCKER-COMPOSE.txt` (mulai baris `  dashboard:`) ke bagian bawah `services:`, tepat setelah blok `airflow-scheduler` dan sebelum baris `volumes:` yang paling kiri. Pastikan `dashboard:` diawali 2 spasi, sejajar dengan `airflow-scheduler:`.
3. Di terminal VS Code (folder `etl-batch`):
   ```
   docker compose config --quiet
   docker compose up -d --build dashboard
   ```
   Perintah pertama mengecek YAML; kalau tidak muncul apa-apa berarti benar. Build pertama sekitar 1-3 menit.
4. Buka http://localhost:8501.

### Mengubah tampilan

Folder `dashboard` di-mount ke container, jadi cukup edit `app.py` lalu simpan; halaman di browser akan memuat ulang sendiri. Tombol **Muat ulang data** di sidebar mengambil data terbaru (data juga diperbarui otomatis setiap 5 menit).

### Kalau dashboard bermasalah

- `docker compose logs dashboard --tail 50` untuk melihat error.
- "Tidak bisa terhubung ke database": cek `docker compose ps`, pastikan `wiki-target-postgres` statusnya healthy.
- Halaman perkiraan bilang hasil model belum ada: jalankan DAG `wiki_histori_forecast` dulu.
- Status topik masih "Mengamati": wajar di hari-hari awal. Pembanding jam yang sama butuh data 3-7 hari, jadi biarkan Docker tetap menyala.

## Dashboard publik (Streamlit Community Cloud + Neon)

Pipeline tetap jalan di laptop. Setelah setiap run, task `sinkron_cloud` mengirim tabel hasil
ke PostgreSQL gratis di Neon, dan dashboard di Streamlit Community Cloud membaca dari sana.
Selama laptop menyala, dashboard publik ikut bertambah datanya setiap jam.

```
Laptop (Docker): Airflow -> PySpark -> Parquet + PostgreSQL lokal --sinkron_cloud--> Neon --> Streamlit Cloud (link publik)
```

- Yang dikirim hanya tabel yang dibaca dashboard: 72 jam terakhir untuk data per jam
  (500 artikel teratas per jam + 5 teratas tiap topik), dan semua data harian + hasil model.
- Alamat Neon disimpan di `etl-batch/.env` (laptop) dan di Settings > Secrets (Streamlit Cloud).
  Keduanya tidak ikut ke GitHub.
- Kalau `WIKI_CLOUD_DB_URL` kosong, `sinkron_cloud` dilewati, jadi teman yang hanya menjalankan
  lokal tidak perlu akun Neon.
- Saat laptop mati, dashboard publik tetap bisa dibuka, hanya datanya tidak bertambah.

## Kalau ada masalah

| Gejala | Penyebab dan solusi |
| --- | --- |
| `port is already allocated` saat `docker compose up` | Port 5433 atau 8081 dipakai project lain. Matikan project itu (Langkah 2). |
| Laptop sangat lambat / container restart terus | RAM kurang. Pastikan `.wslconfig` sudah dibuat, tutup Chrome dan aplikasi lain, lalu cek pemakaian RAM dengan `docker stats`. |
| `pyspark_transform` gagal dengan `OutOfMemoryError` atau `Killed` | Turunkan beban: di `docker-compose.yml` ubah `WIKI_MAKS_JAM_PER_RUN=1`, lalu `docker compose up -d`. |
| `pyspark_transform` gagal saat mengunduh `org.postgresql` | Spark perlu internet untuk mengunduh driver JDBC sekali di awal. Cek koneksi internet, lalu klik task → **Clear** untuk mengulang. |
| `unduh_dan_cek_input` gagal dengan `403` atau koneksi ditolak | Jaringan memblokir Wikimedia, atau email di `WIKI_USER_AGENT` belum diganti. Coba hotspot HP. |
| `siapkan_peta_topik` lama sekali | Normal di run pertama (memanggil API untuk banyak kategori). Lihat lognya: setiap kategori yang selesai akan tercetak. |
| Ada `[PERINGATAN] Kategori tidak ditemukan` di log | Nama kategori di `topik.json` tidak ada di Wikipedia. Perbaiki namanya, hapus `data/reference/peta_topik.csv`, lalu trigger DAG lagi. |
| `ambil_histori` gagal di tengah jalan | Klik task → **Clear**, atau trigger ulang DAG. Pengambilan dilanjutkan dari artikel yang belum diambil. |
| `spark_histori_etl` atau `spark_forecast` gagal karena memori | Pastikan DAG lain tidak sedang menjalankan Spark (seharusnya sudah diatur pool). Kalau masih gagal, ubah `SPARK_DRIVER_MEMORY=1g` menjadi `1500m` di `docker-compose.yml` dan naikkan `memory` di `.wslconfig` ke `5GB` kalau RAM laptop memungkinkan. |
| Perubahan kode tidak terbaca | Kode di `dags/` dan `scripts/` langsung terbaca tanpa restart. Untuk perubahan di `docker-compose.yml`, jalankan `docker compose up -d` lagi. |

Untuk melihat log container secara langsung:
```
docker compose logs -f airflow-scheduler
```

---

## Menjalankan script secara manual (untuk debug)

```
docker compose exec airflow-scheduler python /opt/airflow/scripts/unduh_pageviews.py
docker compose exec airflow-scheduler python /opt/airflow/scripts/spark_pageviews_etl.py
docker compose exec airflow-scheduler python /opt/airflow/scripts/bangun_peta_topik.py
```

---

## Bahan menjawab dosen

**Kenapa Parquet?** (dosen meminta 3 alasan di w9)
1. **Kolumnar:** saat query hanya butuh kolom `views`, kolom lain tidak ikut dibaca, sehingga jauh lebih cepat.
2. **Terkompresi:** ukurannya jauh lebih kecil daripada CSV untuk data yang sama.
3. **Menyimpan tipe data dan bisa dipartisi:** data kita dipartisi per jam (`jam=2026121013`), jadi memproses ulang satu jam cukup mengganti satu partisi.

**Kenapa PostgreSQL?**
- Data hasil olahan berbentuk tabel terstruktur (jam × topik × views), cocok untuk SQL.
- Mendukung **UPSERT** (`ON CONFLICT DO UPDATE`), sehingga pipeline aman dijalankan ulang tanpa duplikat.
- Bisa langsung dibaca DBeaver dan dashboard; data mart berisi agregat saja, sesuai arahan dosen.

**Kenapa tidak semua artikel masuk PostgreSQL?**
Satu jam bisa berisi ratusan ribu artikel idwiki. Data lengkapnya disimpan di **Parquet (data lake)**, sedangkan PostgreSQL hanya menyimpan artikel bertopik + 500 artikel teratas per jam (yang dibutuhkan dashboard).

**Bagaimana kalau file terlambat atau laptop mati?**
File Wikimedia biasanya terbit sekitar 3 jam setelah jamnya, kadang lebih lama. Setiap run, pipeline mengecek `etl_log` dan mengunduh jam-jam yang belum diproses dalam 48 jam terakhir. Jadi data yang terlewat terisi sendiri.

---

## Status pengujian

- Pipeline per jam sudah **berjalan dengan data asli** di laptop kelompok (5-5,7 juta baris per jam), dan total views-nya sudah dicocokkan dengan API resmi Wikimedia.
- Tahap forecasting diuji dengan **data histori contoh** (7 tahun × 96 artikel) dan PostgreSQL lokal: pengambilan histori (termasuk lanjut setelah terputus, coba ulang saat server sibuk, dan penyegaran), Spark ETL histori, model MLlib dengan walk-forward 8 minggu (sekitar 2 menit), dan semua DAG terbaca oleh Airflow 2.8.1 tanpa error.
- Tahap forecasting **belum dijalankan dengan histori asli di Docker**, karena komputer Claude tidak bisa mengakses API Wikimedia maupun menjalankan Docker. Angka MAPE dengan data asli akan berbeda dari data contoh. Kalau ada error, kirim isi **Log** task yang merah.
