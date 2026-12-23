# Wiki Pulse Indonesia

**Wiki Pulse Indonesia** merupakan sistem pemantauan dan peramalan perhatian publik berbasis data pageviews Wikipedia. Sistem ini mengolah data kunjungan Wikipedia bahasa Indonesia untuk mengidentifikasi perubahan pola perhatian terhadap berbagai topik, mendeteksi peningkatan aktivitas yang tidak biasa, serta memperkirakan jumlah kunjungan pada periode mendatang.

Pemrosesan data dilakukan secara berkala menggunakan Apache Airflow dan PySpark, dengan PostgreSQL sebagai data warehouse dan Apache Parquet sebagai media penyimpanan data. Hasil pengolahan disajikan melalui dashboard interaktif berbasis Streamlit.

## Gambaran Umum

Wiki Pulse dirancang untuk mengamati dinamika perhatian publik melalui aktivitas pembacaan artikel Wikipedia bahasa Indonesia. Sistem menggunakan jumlah pageviews sebagai indikator aktivitas pembacaan, bukan sebagai ukuran jumlah pembaca unik atau representasi langsung opini publik.

Analisis dilakukan terhadap delapan kelompok topik:

- Bencana
- Kesehatan
- Politik
- Hukum dan Kriminalitas
- Ekonomi
- Olahraga
- Transportasi dan Perjalanan
- Hiburan

Sistem mengintegrasikan tiga proses utama, yaitu pemantauan pageviews per jam, deteksi anomali, dan forecasting pageviews harian untuk tujuh hari ke depan.

## Fitur Utama

### 1. Pemantauan Perhatian per Jam

Mengolah data pageviews Wikimedia untuk memantau aktivitas pembacaan artikel secara berkala.

Fitur yang tersedia meliputi:
- Pemantauan jumlah pageviews Wikipedia bahasa Indonesia.
- Distribusi pageviews berdasarkan delapan topik.
- Daftar artikel dengan jumlah pembaca tertinggi.
- Visualisasi perubahan pageviews selama 48 jam terakhir.
- Pemantauan volume data yang diproses oleh pipeline.

### 2. Deteksi Lonjakan Perhatian

Mengidentifikasi perubahan jumlah pageviews yang menyimpang dari pola historis suatu topik.

Deteksi dilakukan dengan membandingkan pageviews aktual terhadap baseline historis menggunakan Z-score dan rasio peningkatan.

Hasil deteksi dikelompokkan menjadi empat status:

- **Heboh:** peningkatan perhatian yang sangat signifikan.
- **Ramai:** peningkatan perhatian yang terdeteksi.
- **Tenang:** aktivitas relatif stabil.
- **Sepi:** aktivitas berada di bawah kondisi normal.

### 3. Riwayat Lonjakan Perhatian

Menyimpan dan menyajikan kejadian lonjakan perhatian yang terdeteksi dalam tujuh hari terakhir.

Informasi yang ditampilkan meliputi:
- Topik yang mengalami lonjakan.
- Periode dimulainya dan berakhirnya kejadian.
- Waktu puncak lonjakan.
- Status lonjakan.
- Rasio peningkatan tertinggi terhadap baseline.
- Durasi kejadian berdasarkan catatan jam yang tersedia.

Pengamatan dengan status lonjakan yang berurutan pada topik yang sama dikelompokkan menjadi satu kejadian untuk menghindari pencatatan berulang.

### 4. Peramalan Perhatian Tujuh Hari

Memperkirakan jumlah pageviews harian untuk setiap topik selama tujuh hari ke depan menggunakan model machine learning berbasis Apache Spark MLlib.

Fitur ini menyediakan:
- Grafik histori pageviews dan hasil forecasting.
- Perbandingan performa tiga model.
- Evaluasi menggunakan MAPE, MAE, dan RMSE.
- Informasi fitur yang paling berpengaruh terhadap prediksi.

### 5. Dashboard Interaktif

Hasil pengolahan data disajikan melalui dua halaman utama:

- **Pantauan per Jam:** menampilkan aktivitas pembacaan artikel, distribusi topik, status deteksi lonjakan, riwayat kejadian, dan peringkat artikel.
- **Perkiraan 7 Hari:** menampilkan histori pageviews, hasil forecasting, perbandingan model, evaluasi performa, dan feature importance.

Dashboard juga dilengkapi animasi pergerakan angka (*count-up animation*) pada indikator numerik untuk meningkatkan pengalaman visual pengguna.

## Arsitektur Sistem

Wiki Pulse menggunakan arsitektur ETL batch dengan Apache Airflow sebagai pengatur alur kerja, PySpark untuk pemrosesan data, Parquet sebagai media penyimpanan data hasil transformasi, dan PostgreSQL sebagai data warehouse.

Alur sistem secara umum:

```text
Wikimedia Pageviews Dumps
          |
          v
     Apache Airflow
          |
          v
     Data Extraction
          |
          v
       PySpark
          |
          +----------------------+
          |                      |
          v                      v
    Parquet Data Lake       PostgreSQL
                            Data Warehouse
                                 |
                    +------------+------------+
                    |                         |
                    v                         v
             Anomaly Detection           Forecasting
                    |                         |
                    +------------+------------+
                                 |
                                 v
                         Streamlit Dashboard
```

Untuk penyajian dashboard publik, data yang diperlukan disinkronkan dari PostgreSQL lokal ke Neon PostgreSQL, kemudian diakses melalui Streamlit Community Cloud.

## Proses Pengolahan Data

### 1. ETL Pageviews per Jam

Pipeline utama mengambil data dari Wikimedia Pageviews Dumps dan menjalankan tahapan berikut:

1. **Extract:** mengunduh dan memvalidasi file pageviews per jam.
2. **Transform:** menyaring artikel Wikipedia bahasa Indonesia, mengolah jumlah pageviews, dan memetakan artikel ke dalam kategori topik.
3. **Load:** menyimpan data hasil transformasi ke Parquet dan PostgreSQL.
4. **Deteksi Anomali:** menghitung baseline, Z-score, rasio peningkatan, dan status perhatian setiap topik.
5. **Pembersihan:** menghapus file mentah yang telah selesai diproses sesuai konfigurasi pipeline.

Proses ETL utama dijalankan secara otomatis setiap jam melalui Apache Airflow.

### 2. Pemetaan Topik

Artikel Wikipedia dikelompokkan berdasarkan informasi kategori Wikipedia dan pencocokan pola judul artikel.

Konfigurasi kategori dan pola pencocokan disimpan dalam:

`etl-batch/data/reference/topik.json`

Hasil pemetaan digunakan untuk mengagregasikan pageviews pada tingkat topik.

### 3. Pengolahan Data Historis

Data historis pageviews harian diperoleh melalui Wikimedia Analytics API, mencakup periode sejak 1 Januari 2020 untuk artikel yang termasuk dalam pemetaan topik.

Data pada tingkat artikel kemudian diagregasikan menjadi jumlah pageviews harian per topik dan disimpan dalam tabel `fact_topik_daily`.

## Metodologi Forecasting

Forecasting menggunakan Apache Spark MLlib dengan tiga model berikut:

| Model | Deskripsi |
|---|---|
| Seasonal Naive | Menggunakan jumlah pageviews pada hari yang sama di minggu sebelumnya sebagai nilai prediksi. |
| Linear Regression | Memodelkan hubungan antara fitur historis dan kalender secara linear. |
| Gradient Boosted Trees (GBT) | Menggabungkan sejumlah decision tree untuk mempelajari pola prediksi secara bertahap. |

### Fitur Prediktor

Model menggunakan kombinasi fitur historis dan kalender, meliputi:

- Lag pageviews 7, 14, 21, dan 28 hari.
- Rata-rata pageviews selama tujuh hari.
- Hari dalam minggu dan bulan.
- Indikator akhir pekan.
- Hari libur nasional.
- Indikator Ramadan dan Lebaran.
- Identitas topik.

Target prediksi berupa perubahan logaritmik pageviews relatif terhadap rata-rata historis 28 hari. Pendekatan ini digunakan untuk menangani perbedaan skala pageviews antar-topik.

### Evaluasi Model

Evaluasi dilakukan menggunakan metode *walk-forward validation* dengan delapan periode pengujian mingguan. Pada setiap periode, model dilatih menggunakan data sebelum periode pengujian dan dievaluasi pada data setelahnya.

Metrik evaluasi yang digunakan:

| Metrik | Kegunaan |
|---|---|
| MAPE | Mengukur rata-rata kesalahan prediksi dalam persentase. |
| MAE | Mengukur rata-rata selisih absolut antara nilai aktual dan prediksi. |
| RMSE | Mengukur kesalahan prediksi dengan memberikan penalti lebih besar pada kesalahan ekstrem. |

Model terpilih kemudian digunakan untuk menghasilkan prediksi pageviews selama tujuh hari ke depan untuk setiap topik.

## Teknologi yang Digunakan

| Komponen | Teknologi |
|---|---|
| Sumber Data | Wikimedia Pageviews Dumps dan Wikimedia Analytics API |
| Orkestrasi Workflow | Apache Airflow |
| Pemrosesan Data | Apache PySpark |
| Penyimpanan Data Lake | Apache Parquet |
| Data Warehouse | PostgreSQL |
| Machine Learning | Apache Spark MLlib |
| Dashboard | Streamlit |
| Database Cloud | Neon PostgreSQL |
| Deployment | Streamlit Community Cloud |
| Containerization | Docker dan Docker Compose |

## Struktur Direktori

```text
wiki-pulse/
├── README.md
├── wslconfig-contoh.txt
└── etl-batch/
    ├── docker-compose.yml
    ├── dags/
    │   ├── wiki_pageviews_hourly_dag.py
    │   ├── wiki_peta_topik_dag.py
    │   ├── wiki_histori_forecast_dag.py
    │   └── wiki_airflow_util.py
    ├── scripts/
    │   ├── wiki_common.py
    │   ├── unduh_pageviews.py
    │   ├── spark_pageviews_etl.py
    │   ├── bangun_peta_topik.py
    │   ├── ambil_histori.py
    │   ├── spark_histori_etl.py
    │   └── spark_forecast.py
    ├── sql/
    │   ├── init_wiki.sql
    │   ├── upsert_hourly.sql
    │   ├── hitung_lonjakan.sql
    │   ├── upsert_daily.sql
    │   └── upsert_forecast.sql
    └── dashboard/
        ├── app.py
        ├── Dockerfile
        ├── requirements.txt
        ├── secrets-contoh.toml
        ├── .streamlit/
        └── static/
```

Direktori `data/raw`, `data/lake`, dan `logs` dibuat secara otomatis selama pipeline berjalan.

## Instalasi dan Menjalankan Project

### Persyaratan

- Docker Desktop
- Docker Compose
- Visual Studio Code
- Git
- Koneksi internet

### 1. Clone Repository

```bash
git clone <repository-url>
cd wiki-pulse/etl-batch
```

### 2. Konfigurasi Environment

Sesuaikan nilai `WIKI_USER_AGENT` pada `docker-compose.yml` menggunakan alamat email kontak yang valid.

Konfigurasikan variabel lingkungan dan kredensial database sesuai kebutuhan. Informasi sensitif disimpan secara lokal dan tidak disertakan dalam repository.

### 3. Menjalankan Container

```bash
docker compose up -d
```

Periksa status container:

```bash
docker compose ps
```

Pastikan service Airflow dan PostgreSQL berjalan dengan baik.

### 4. Menjalankan Pipeline

Buka Apache Airflow melalui:

`http://localhost:8081`

Aktifkan dan jalankan DAG `wiki_pageviews_hourly` untuk memulai pemrosesan data per jam.

Untuk pengolahan data historis dan forecasting, jalankan DAG `wiki_histori_forecast`.

### 5. Mengakses Dashboard

Buka dashboard melalui:

`http://localhost:8501`

Dashboard membaca data hasil pengolahan dari PostgreSQL dan menyajikan informasi monitoring serta forecasting.

## Deployment Dashboard Publik

Wiki Pulse mendukung deployment dashboard menggunakan Streamlit Community Cloud dengan Neon PostgreSQL sebagai database cloud.

Alur integrasi:

```text
Laptop Lokal
     |
     v
Apache Airflow
     |
     v
PySpark Processing
     |
     v
PostgreSQL Lokal
     |
     | Sinkronisasi Data
     v
Neon PostgreSQL
     |
     v
Streamlit Community Cloud
```

Pipeline lokal mengirimkan data yang diperlukan dashboard ke Neon PostgreSQL melalui proses sinkronisasi.

Konfigurasi koneksi database menggunakan variabel:

- `WIKI_CLOUD_DB_URL`: koneksi dari pipeline lokal ke Neon PostgreSQL.
- `WIKI_DB_URL`: koneksi dari dashboard ke database yang digunakan.

Pada deployment Streamlit Community Cloud, `WIKI_DB_URL` disimpan melalui pengaturan Secrets aplikasi. Kredensial database tidak boleh disimpan dalam repository publik.

**Retensi data:** Data per jam (`mart_topik_hourly`, `mart_lonjakan_hourly`, `fact_artikel_hourly`) disimpan di Neon untuk 168 jam (7 hari) terakhir, sehingga arsip lonjakan tujuh hari tampil penuh di dashboard publik. Tabel `dim_artikel_topik` ikut dikirim ulang setiap kali peta topik mingguan berubah.

## Skema Penyimpanan Data

Penyimpanan data dibagi menjadi dua komponen utama:

- **Parquet:** menyimpan data hasil pengolahan dalam format kolumnar pada data lake.
- **PostgreSQL:** menyimpan data terstruktur untuk kebutuhan agregasi, deteksi anomali, evaluasi model, forecasting, dan dashboard.

Tabel utama yang digunakan:

| Tabel | Deskripsi |
|---|---|
| `fact_artikel_hourly` | Data pageviews artikel per jam. |
| `mart_topik_hourly` | Agregasi pageviews per topik per jam. |
| `mart_lonjakan_hourly` | Hasil deteksi anomali per topik per jam. |
| `fact_topik_daily` | Histori pageviews harian per topik. |
| `mart_forecast_daily` | Hasil prediksi historis dan forecasting. |
| `mart_evaluasi_model` | Metrik evaluasi model forecasting. |
| `mart_feature_importance` | Nilai kepentingan fitur pada model. |
| `etl_log` | Catatan pemrosesan data ETL. |

## Referensi

- [Wikimedia Pageviews](https://wikitech.wikimedia.org/wiki/Analytics/AQS/Pageviews)
- [Wikimedia Dumps](https://dumps.wikimedia.org/)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Streamlit Documentation](https://docs.streamlit.io/)
- [Neon Documentation](https://neon.com/docs)

## Lisensi dan Sumber Data

Data pageviews diperoleh dari Wikimedia untuk keperluan analisis aktivitas pembacaan artikel. Penggunaan dan distribusi data mengikuti ketentuan serta kebijakan penggunaan data Wikimedia yang berlaku.

---

**Wiki Pulse Indonesia**  
Sistem Pemantauan dan Peramalan Perhatian Publik Berbasis Wikipedia