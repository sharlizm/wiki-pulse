"""
TRANSFORM + LOAD (PySpark) - Olah file pageviews per jam menjadi data per artikel dan per topik.

Alur:
  data/raw/*.gz (semua wiki, jutaan baris per jam)
      |  EXTRACT: baca teks, pecah kolom, ambil jam dari nama file
      v
  statistik per file (baris total, baris idwiki)      -> staging_etl_log
      |
      |  TRANSFORM:
      |   - saring Wikipedia Indonesia (id + id.m), buang halaman non-artikel
      |   - gabungkan desktop + mobile per artikel per jam
      |   - petakan artikel ke topik: peta kategori dulu, lalu pola judul (regex)
      v
  Parquet data/lake/idwiki_hourly/ (SEMUA artikel idwiki, data lake)
  staging_artikel_hourly  (artikel bertopik + 500 teratas per jam)
  staging_topik_hourly    (total views per topik per jam + "semua")

Upsert dari staging ke fact/mart dilakukan task SQL berikutnya di DAG.

Cara pakai manual (di dalam container):
    python /opt/airflow/scripts/spark_pageviews_etl.py
"""

import json
import os
import sys
import time

# Semua jam diproses dalam UTC (Python dan Java), supaya tidak bergeser 7 jam
os.environ["TZ"] = "UTC"
time.tzset()

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wiki_common as wc  # noqa: E402

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402


def buat_spark():
    builder = (
        SparkSession.builder
        .appName("WikiPulse-PageviewsHourlyETL")
        .master("local[2]")                                   # 2 core saja, hemat laptop
        .config("spark.driver.memory", wc.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "8")          # default 200 terlalu banyak
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if wc.SPARK_JDBC_PACKAGE:
        # Driver JDBC PostgreSQL (diunduh otomatis dari Maven saat pertama kali)
        builder = builder.config("spark.jars.packages", wc.SPARK_JDBC_PACKAGE)
    return builder.getOrCreate()


def ekspresi_topik_regex(config):
    """CASE WHEN berantai dari pola_judul tiap topik, sesuai urutan prioritas."""
    ekspr = None
    for t in config["topik"]:
        pola = t.get("pola_judul")
        if not pola:
            continue
        cocok = F.col("judul").rlike(pola)
        ekspr = F.when(cocok, F.lit(t["kode"])) if ekspr is None else ekspr.when(cocok, F.lit(t["kode"]))
    return ekspr.otherwise(F.lit(None)) if ekspr is not None else F.lit(None)


def baca_peta_topik(spark):
    skema = StructType([
        StructField("judul", StringType()),
        StructField("topik", StringType()),
        StructField("kategori_asal", StringType()),
    ])
    if not os.path.exists(wc.FILE_PETA_TOPIK):
        print(">> [PERINGATAN] peta_topik.csv belum ada, hanya pola judul yang dipakai.")
        return spark.createDataFrame([], skema)
    return (spark.read.option("header", True).schema(skema).csv(wc.FILE_PETA_TOPIK)
            .select("judul", F.col("topik").alias("topik_kategori"))
            .dropDuplicates(["judul"]))


def run_etl():
    files = sorted(f for f in os.listdir(wc.FOLDER_RAW) if f.endswith(".gz")) \
        if os.path.isdir(wc.FOLDER_RAW) else []
    if not files:
        print(">> Tidak ada file di data/raw/. Tidak ada yang diproses.")
        return
    paths = [os.path.join(wc.FOLDER_RAW, f) for f in files]
    print(f">> [EXTRACT] {len(paths)} file: {files}")

    with open(wc.FILE_TOPIK, encoding="utf-8") as f:
        config = json.load(f)

    mulai = time.time()
    spark = buat_spark()
    spark.sparkContext.setLogLevel("ERROR")

    jdbc_url = f"jdbc:postgresql://{wc.PG_HOST}:{wc.PG_PORT}/{wc.PG_DB}"
    db_props = {"user": wc.PG_USER, "password": wc.PG_PASSWORD,
                "driver": "org.postgresql.Driver", "batchsize": "10000"}

    # --------------------------------------------------------------------------
    # EXTRACT: 1 baris teks = "domain_code page_title count_views total_response_size"
    # --------------------------------------------------------------------------
    # get() = ambil elemen ke-n, hasilnya NULL (bukan error) kalau barisnya rusak/kurang kolom.
    # try_cast = kalau views bukan angka, hasilnya NULL (bukan error).
    bagian = "split(value, ' ')"
    mentah = (
        spark.read.text(paths)
        .withColumn("nama_file", F.regexp_extract(F.input_file_name(), r"(pageviews-\d{8}-\d{6}\.gz)", 1))
        .withColumn("jam_utc", F.to_timestamp(
            F.concat(
                F.regexp_extract(F.col("nama_file"), r"pageviews-(\d{8})-(\d{2})", 1),
                F.regexp_extract(F.col("nama_file"), r"pageviews-(\d{8})-(\d{2})", 2),
            ),
            "yyyyMMddHH"))
        .select(
            "nama_file", "jam_utc",
            F.expr(f"get({bagian}, 0)").alias("domain"),
            F.expr(f"get({bagian}, 1)").alias("judul"),
            F.expr(f"try_cast(get({bagian}, 2) AS BIGINT)").alias("views"),
        )
    )
    is_idwiki = F.col("domain").isin(wc.KODE_IDWIKI) & F.col("views").isNotNull()

    # Statistik per file (dipakai untuk etl_log dan cerita "Big Data" di presentasi)
    statistik = (
        mentah.groupBy("nama_file", "jam_utc").agg(
            F.count(F.lit(1)).alias("baris_total"),
            F.sum(F.when(is_idwiki, 1).otherwise(0)).alias("baris_idwiki"),
            F.sum(F.when(is_idwiki, F.col("views")).otherwise(0)).alias("views_idwiki"),
        )
    )

    # --------------------------------------------------------------------------
    # TRANSFORM
    # --------------------------------------------------------------------------
    idwiki = mentah.filter(is_idwiki & ~F.col("judul").rlike(wc.POLA_BUKAN_ARTIKEL))

    per_artikel = idwiki.groupBy("jam_utc", "judul").agg(
        F.sum("views").alias("views"),
        F.sum(F.when(F.col("domain") == "id", F.col("views")).otherwise(0)).alias("views_desktop"),
        F.sum(F.when(F.col("domain") == "id.m", F.col("views")).otherwise(0)).alias("views_mobile"),
    )

    peta = baca_peta_topik(spark)
    topik_regex = ekspresi_topik_regex(config)
    artikel = (
        per_artikel.join(F.broadcast(peta), on="judul", how="left")
        .withColumn("topik_regex", topik_regex)
        .withColumn("topik", F.coalesce("topik_kategori", "topik_regex", F.lit("lainnya")))
        .withColumn("sumber_topik",
                    F.when(F.col("topik_kategori").isNotNull(), "kategori")
                    .when(F.col("topik_regex").isNotNull(), "pola_judul")
                    .otherwise("lainnya"))
        .withColumn("peringkat", F.row_number().over(
            Window.partitionBy("jam_utc").orderBy(F.desc("views"), F.asc("judul"))))
        .drop("topik_kategori", "topik_regex")
        .cache()
    )

    # --------------------------------------------------------------------------
    # LOAD 1: data lake Parquet (semua artikel idwiki, dipartisi per jam)
    # Mode dynamic overwrite: kalau jam yang sama diproses ulang, partisinya diganti
    # (tidak dobel).
    # --------------------------------------------------------------------------
    (artikel.withColumn("jam", F.date_format("jam_utc", "yyyyMMddHH"))
     .write.mode("overwrite").partitionBy("jam")
     .parquet(os.path.join(wc.FOLDER_LAKE, "idwiki_hourly")))

    # --------------------------------------------------------------------------
    # LOAD 2: tabel staging di PostgreSQL
    # --------------------------------------------------------------------------
    staging_artikel = artikel.filter(
        (F.col("topik") != "lainnya") | (F.col("peringkat") <= wc.TOP_N_ARTIKEL)
    ).select("jam_utc", "judul", "topik", "sumber_topik", "views",
             "views_desktop", "views_mobile", "peringkat")

    per_topik = artikel.groupBy("jam_utc", "topik").agg(
        F.sum("views").alias("views"), F.count(F.lit(1)).alias("jumlah_artikel"))
    semua = artikel.groupBy("jam_utc").agg(
        F.sum("views").alias("views"), F.count(F.lit(1)).alias("jumlah_artikel")
    ).withColumn("topik", F.lit("semua"))
    staging_topik = per_topik.unionByName(semua)

    staging_artikel.write.jdbc(jdbc_url, "staging_artikel_hourly", mode="overwrite", properties=db_props)
    staging_topik.write.jdbc(jdbc_url, "staging_topik_hourly", mode="overwrite", properties=db_props)
    statistik.write.jdbc(jdbc_url, "staging_etl_log", mode="overwrite", properties=db_props)

    # --------------------------------------------------------------------------
    # Ringkasan untuk log Airflow
    # --------------------------------------------------------------------------
    durasi = time.time() - mulai
    print("\n>> [RINGKASAN]")
    for r in statistik.orderBy("jam_utc").collect():
        print(f"   {r['jam_utc']:%Y-%m-%d %H}:00 UTC | baris semua wiki: {r['baris_total']:,} | "
              f"baris idwiki: {r['baris_idwiki']:,} | views idwiki: {r['views_idwiki']:,}")
    for r in staging_topik.groupBy("topik").agg(F.sum("views").alias("v")).orderBy(F.desc("v")).collect():
        print(f"   topik {r['topik']:<22} {r['v']:>12,} views")
    print(f">> [SUKSES] {staging_artikel.count():,} baris artikel ke staging, "
          f"selesai dalam {durasi:.0f} detik.")
    spark.stop()


if __name__ == "__main__":
    run_etl()
