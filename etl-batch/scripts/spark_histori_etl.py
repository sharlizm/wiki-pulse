"""
TRANSFORM + LOAD HISTORI (PySpark) - Histori harian per artikel -> total harian per topik.

Alur:
  data/histori/raw/*.tsv.gz   (judul, tanggal, views; puluhan juta baris)
      |  - buang duplikat (judul, tanggal): kalau ada data penyegaran, yang terbaru dipakai
      |  - petakan artikel ke topik memakai peta_topik.csv TERBARU
      v
  Parquet data/lake/idwiki_daily/ (semua baris per artikel, dipartisi per tahun)
  staging_topik_daily (total views per topik per hari + 'semua')  -> upsert ke fact_topik_daily

Karena topik dipetakan ulang setiap run, perubahan peta topik langsung berlaku
untuk seluruh histori tanpa perlu mengunduh ulang dari API.
"""

import os
import sys
import time

os.environ["TZ"] = "UTC"
time.tzset()

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wiki_common as wc  # noqa: E402

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType  # noqa: E402


def buat_spark():
    builder = (
        SparkSession.builder
        .appName("WikiPulse-HistoriDailyETL")
        .master("local[2]")
        .config("spark.driver.memory", wc.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if wc.SPARK_JDBC_PACKAGE:
        builder = builder.config("spark.jars.packages", wc.SPARK_JDBC_PACKAGE)
    return builder.getOrCreate()


def run_etl():
    if not os.path.isdir(wc.FOLDER_HISTORI_RAW) or not any(
            f.endswith(".tsv.gz") for f in os.listdir(wc.FOLDER_HISTORI_RAW)):
        sys.exit("Belum ada file histori. Jalankan ambil_histori.py dulu.")

    mulai = time.time()
    spark = buat_spark()
    spark.sparkContext.setLogLevel("ERROR")
    jdbc_url = f"jdbc:postgresql://{wc.PG_HOST}:{wc.PG_PORT}/{wc.PG_DB}"
    db_props = {"user": wc.PG_USER, "password": wc.PG_PASSWORD,
                "driver": "org.postgresql.Driver", "batchsize": "10000"}

    # --------------------------------------------------------------------------
    # EXTRACT
    # --------------------------------------------------------------------------
    skema = StructType([
        StructField("judul", StringType()),
        StructField("tanggal", DateType()),
        StructField("views", LongType()),
    ])
    mentah = (
        spark.read.option("sep", "\t").option("quote", "").schema(skema)
        .csv(os.path.join(wc.FOLDER_HISTORI_RAW, "*.tsv.gz"))
        .withColumn("stempel", F.regexp_extract(F.input_file_name(), r"-(\d{14,20})-", 1))
        .filter(F.col("judul").isNotNull() & F.col("tanggal").isNotNull() & F.col("views").isNotNull())
    )

    # --------------------------------------------------------------------------
    # TRANSFORM 1: buang duplikat, ambil data dari file paling baru
    # --------------------------------------------------------------------------
    # max_by(views, stempel) = ambil views dari file dengan stempel waktu terbesar (terbaru).
    # Lebih hemat memori daripada Window karena bisa diagregasi sebagian sebelum shuffle.
    bersih = (mentah.groupBy("judul", "tanggal")
              .agg(F.max_by("views", "stempel").alias("views")))

    # Data lake: histori per artikel (tanpa baris total __SEMUA__)
    per_artikel = bersih.filter(F.col("judul") != "__SEMUA__").cache()
    (per_artikel.withColumn("tahun", F.year("tanggal"))
     .write.mode("overwrite").partitionBy("tahun")
     .parquet(os.path.join(wc.FOLDER_LAKE, "idwiki_daily")))

    # --------------------------------------------------------------------------
    # TRANSFORM 2: petakan ke topik (peta terbaru), jumlahkan per hari
    # --------------------------------------------------------------------------
    peta = (spark.read.option("header", True).csv(wc.FILE_PETA_TOPIK)
            .select("judul", "topik").dropDuplicates(["judul"]))
    per_topik = (per_artikel.join(F.broadcast(peta), on="judul", how="inner")
                 .groupBy("tanggal", "topik")
                 .agg(F.sum("views").alias("views"),
                      F.countDistinct("judul").alias("jumlah_artikel")))
    semua = (bersih.filter(F.col("judul") == "__SEMUA__")
             .select("tanggal", F.lit("semua").alias("topik"), "views",
                     F.lit(None).cast("int").alias("jumlah_artikel")))
    staging = per_topik.unionByName(semua)

    # --------------------------------------------------------------------------
    # LOAD
    # --------------------------------------------------------------------------
    staging.write.jdbc(jdbc_url, "staging_topik_daily", mode="overwrite", properties=db_props)

    n_baris = per_artikel.count()
    n_artikel = per_artikel.select("judul").distinct().count()
    rentang = per_artikel.agg(F.min("tanggal"), F.max("tanggal")).first()
    print("\n>> [RINGKASAN HISTORI]")
    print(f"   Baris per artikel per hari : {n_baris:,}")
    print(f"   Jumlah artikel             : {n_artikel:,}")
    print(f"   Rentang tanggal            : {rentang[0]} s.d. {rentang[1]}")
    for r in staging.groupBy("topik").agg(F.avg("views").alias("rata")).orderBy(F.desc("rata")).collect():
        print(f"   rata-rata harian {r['topik']:<22} {r['rata']:>14,.0f} views")
    print(f">> [SUKSES] selesai dalam {time.time() - mulai:.0f} detik.")
    spark.stop()


if __name__ == "__main__":
    run_etl()
