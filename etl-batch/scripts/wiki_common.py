"""
Pengaturan bersama untuk semua script pipeline Wiki Pulse.

Semua nilai bisa diganti lewat environment variable (diatur di docker-compose.yml),
jadi script yang sama bisa jalan di dalam Docker maupun di laptop untuk uji coba.
"""

import os

# ------------------------------------------------------------------------------
# LOKASI FOLDER (di dalam container Airflow)
# ------------------------------------------------------------------------------
DATA_ROOT = os.environ.get("WIKI_DATA_ROOT", "/opt/airflow/data")
FOLDER_RAW = os.path.join(DATA_ROOT, "raw")                 # file .gz per jam yang menunggu diproses
FOLDER_REFERENCE = os.path.join(DATA_ROOT, "reference")     # topik.json + peta_topik.csv
FOLDER_LAKE = os.path.join(DATA_ROOT, "lake")               # Parquet hasil saringan idwiki (data lake)
FILE_TOPIK = os.path.join(FOLDER_REFERENCE, "topik.json")
FILE_PETA_TOPIK = os.path.join(FOLDER_REFERENCE, "peta_topik.csv")
FOLDER_HISTORI = os.path.join(DATA_ROOT, "histori")         # histori harian per artikel (TSV.gz)
FOLDER_HISTORI_RAW = os.path.join(FOLDER_HISTORI, "raw")
FILE_HISTORI_SELESAI = os.path.join(FOLDER_HISTORI, "artikel_selesai.txt")

# ------------------------------------------------------------------------------
# SUMBER DATA WIKIMEDIA
# ------------------------------------------------------------------------------
PAGEVIEWS_BASE = "https://dumps.wikimedia.org/other/pageviews"
ANALYTICS_API = "https://wikimedia.org/api/rest_v1/metrics/pageviews"
HISTORI_MULAI = os.environ.get("WIKI_HISTORI_MULAI", "20200101")   # awal histori (YYYYMMDD)
MEDIAWIKI_API = "https://id.wikipedia.org/w/api.php"
# Wikimedia meminta setiap program mencantumkan identitas + kontak.
USER_AGENT = os.environ.get(
    "WIKI_USER_AGENT",
    "FP-BigData-Kelompok8-ITS/1.0 (tugas kuliah; email: ganti@email.com)",
)

# Kode Wikipedia Indonesia di file pageviews: "id" = desktop, "id.m" = mobile
KODE_IDWIKI = ["id", "id.m"]

# Halaman yang bukan artikel (halaman utama, halaman khusus, ruang nama lain)
POLA_BUKAN_ARTIKEL = (
    r"^(Istimewa:|Special:|Wikipedia:|Pengguna:|User:|Berkas:|File:|Templat:|"
    r"Template:|Kategori:|Category:|Bantuan:|Help:|Portal:|Pembicaraan|Modul:|"
    r"MediaWiki:|Halaman_Utama$|Main_Page$|-$)"
)

# ------------------------------------------------------------------------------
# PENGATURAN PIPELINE
# ------------------------------------------------------------------------------
# Berapa jam ke belakang yang dicek kalau ada file yang belum diproses
JAM_LOOKBACK = int(os.environ.get("WIKI_JAM_LOOKBACK", "48"))
# Maksimal file yang diunduh per run DAG (1 file sekitar 35-65 MB)
MAKS_JAM_PER_RUN = int(os.environ.get("WIKI_MAKS_JAM_PER_RUN", "3"))
# Berapa artikel teratas per jam (di luar artikel bertopik) yang disimpan ke PostgreSQL
TOP_N_ARTIKEL = int(os.environ.get("WIKI_TOP_N_ARTIKEL", "500"))

# ------------------------------------------------------------------------------
# DATABASE TARGET (PostgreSQL warehouse)
# ------------------------------------------------------------------------------
PG_HOST = os.environ.get("WIKI_PG_HOST", "target-postgres")
PG_PORT = int(os.environ.get("WIKI_PG_PORT", "5432"))
PG_DB = os.environ.get("WIKI_PG_DB", "wiki_warehouse")
PG_USER = os.environ.get("WIKI_PG_USER", "de_user")
PG_PASSWORD = os.environ.get("WIKI_PG_PASSWORD", "password123")

# Spark
SPARK_DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "1g")
SPARK_JDBC_PACKAGE = os.environ.get("SPARK_JDBC_PACKAGE", "org.postgresql:postgresql:42.6.0")


def koneksi_pg():
    """Koneksi psycopg2 ke warehouse (dipakai script Python biasa, bukan Spark)."""
    import psycopg2
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD,
        connect_timeout=10,
    )


def url_file_jam(jam_utc):
    """URL file pageviews per jam. Contoh: .../2026/2026-12/pageviews-20261210-130000.gz"""
    return (
        f"{PAGEVIEWS_BASE}/{jam_utc:%Y}/{jam_utc:%Y-%m}/"
        f"pageviews-{jam_utc:%Y%m%d-%H}0000.gz"
    )


def nama_file_jam(jam_utc):
    return f"pageviews-{jam_utc:%Y%m%d-%H}0000.gz"
