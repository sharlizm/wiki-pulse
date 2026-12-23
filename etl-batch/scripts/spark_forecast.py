"""
MODELLING (Spark MLlib) - Forecasting views harian per topik, 7 hari ke depan.

Data   : fact_topik_daily (views harian per topik sejak 2020, 8 topik + 'semua')
Target : perubahan log(1 + views) terhadap rata-rata 28 hari terakhir (level).
         Kenapa relatif? Skala topik sangat berbeda ('semua' jutaan, 'bencana' ratusan).
         Dengan target relatif, semua topik punya skala sama, model belajar POLA
         (efek hari, musim, libur), dan prediksi akhir = level x perubahan.
Fitur  : lag 7/14/21/28 hari dan rata-rata 7 hari (semuanya relatif terhadap level),
         hari dalam seminggu, bulan, akhir pekan, libur nasional, Ramadan, Lebaran, topik
         -> semua lag minimal 7 hari, jadi 7 hari ke depan bisa diprediksi sekaligus
            tanpa memprediksi hari per hari.
Model  : 1) seasonal_naive    = views hari yang sama minggu lalu (pembanding/baseline)
         2) linear_regression = MLlib LinearRegression
         3) gbt               = MLlib GBTRegressor (gradient boosted trees)
Evaluasi: walk-forward 8 minggu terakhir. Fold k: latih dengan data sebelum minggu ke-k,
          uji di minggu ke-k. Metrik: MAPE, RMSE, MAE per topik per model.

Hasil (lewat staging, lalu disalin ke mart oleh task SQL):
  staging_forecast_daily     -> mart_forecast_daily (uji + masa_depan)
  staging_evaluasi_model     -> mart_evaluasi_model
  staging_feature_importance -> mart_feature_importance
"""

import os
import statistics
import sys
import time
from datetime import timedelta

os.environ["TZ"] = "UTC"
time.tzset()

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wiki_common as wc  # noqa: E402

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler  # noqa: E402
from pyspark.ml.regression import GBTRegressor, LinearRegression  # noqa: E402
from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

JUMLAH_FOLD = int(os.environ.get("WIKI_FOLD", "8"))
HORIZON = 7

# Hari raya Idulfitri di Indonesia (tanggal 1 Syawal, PERKIRAAN; 2026-2027 belum resmi).
# Dipakai untuk fitur 'lebaran' (H-3 s.d. H+3) dan 'ramadan' (30 hari sebelum Lebaran).
IDULFITRI = ["2020-05-24", "2021-05-13", "2022-05-02", "2023-04-22",
             "2024-04-10", "2025-03-31", "2026-03-20", "2027-03-10"]
# Libur nasional bertanggal tetap (bulan, tanggal)
LIBUR_TETAP = [(1, 1), (5, 1), (6, 1), (8, 17), (12, 25)]

FITUR = ["lag7_rel", "lag14_rel", "lag21_rel", "lag28_rel", "rata7_rel",
         "hari", "bulan", "akhir_pekan", "libur", "lebaran", "ramadan"]


def buat_spark():
    builder = (
        SparkSession.builder
        .appName("WikiPulse-ForecastMLlib")
        .master("local[2]")
        .config("spark.driver.memory", wc.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if wc.SPARK_JDBC_PACKAGE:
        builder = builder.config("spark.jars.packages", wc.SPARK_JDBC_PACKAGE)
    return builder.getOrCreate()


def tambah_kalender(df):
    """Fitur kalender: hari, bulan, akhir pekan, libur tetap, Lebaran, Ramadan."""
    t = F.col("tanggal")
    libur_tetap = F.lit(False)
    for bln, tgl in LIBUR_TETAP:
        libur_tetap = libur_tetap | ((F.month(t) == bln) & (F.dayofmonth(t) == tgl))
    # selisih hari ke setiap tanggal Lebaran (positif = Lebaran masih di depan)
    selisih = [F.datediff(F.to_date(F.lit(d)), t) for d in IDULFITRI]
    dekat_lebaran = F.lit(False)
    bulan_puasa = F.lit(False)
    for s in selisih:
        dekat_lebaran = dekat_lebaran | ((s >= -3) & (s <= 3))
        bulan_puasa = bulan_puasa | ((s >= 1) & (s <= 30))
    return (df
            .withColumn("hari", F.dayofweek(t).cast("double"))           # 1 = Minggu
            .withColumn("bulan", F.month(t).cast("double"))
            .withColumn("akhir_pekan", F.dayofweek(t).isin(1, 7).cast("double"))
            .withColumn("lebaran", dekat_lebaran.cast("double"))
            .withColumn("ramadan", bulan_puasa.cast("double"))
            .withColumn("libur", (libur_tetap | dekat_lebaran).cast("double")))


CAKUPAN_MIN = 0.8      # hari dianggap lengkap kalau jumlah artikelnya >= 80% dari median biasanya
HARI_CEK_CAKUPAN = 60  # rentang hari terakhir yang diperiksa


def batas_data_lengkap(fakta_mentah):
    """Tanggal terakhir yang datanya lengkap untuk SEMUA topik.

    Total per topik dihitung dari histori per artikel. Kalau sebagian artikel belum
    disegarkan, hari-hari terakhir hanya berisi sedikit artikel sehingga angkanya
    anjlok dan MAPE meledak. Hari seperti itu (dan sesudahnya) tidak dipakai.
    """
    akhir = fakta_mentah.agg(F.max("tanggal")).first()[0]
    awal = akhir - timedelta(days=HARI_CEK_CAKUPAN)
    baris = (fakta_mentah.filter((F.col("topik") != "semua") & (F.col("tanggal") > F.lit(awal)))
             .select("tanggal", "topik", "jumlah_artikel").collect())
    if not baris:
        return akhir
    jumlah = {(r["tanggal"], r["topik"]): r["jumlah_artikel"] or 0 for r in baris}
    daftar_topik = sorted({r["topik"] for r in baris})
    hari = [awal + timedelta(days=i) for i in range(1, HARI_CEK_CAKUPAN + 1)]
    median = {t: statistics.median([jumlah.get((h, t), 0) for h in hari]) for t in daftar_topik}
    kurang = [h for h in hari
              if any(jumlah.get((h, t), 0) < CAKUPAN_MIN * median[t] for t in daftar_topik)]
    if not kurang:
        return akhir
    batas = min(kurang) - timedelta(days=1)
    print(f">> [PERINGATAN] Data per artikel belum lengkap mulai {min(kurang)} "
          f"({len(kurang)} hari). Forecast memakai data sampai {batas} saja.")
    return batas


def siapkan_data(spark, jdbc_url, db_props):
    fakta_mentah = spark.read.jdbc(jdbc_url, "fact_topik_daily", properties=db_props)
    batas = batas_data_lengkap(fakta_mentah)
    fakta = (fakta_mentah.filter(F.col("tanggal") <= F.lit(batas))
             .select("tanggal", "topik", F.col("views").cast("double").alias("views")))
    print(f">> Data harian sampai {batas}. Prediksi untuk {HORIZON} hari setelahnya.")

    # Kalender lengkap per topik (tanpa tanggal bolong) + 7 hari ke depan
    rentang = fakta.groupBy("topik").agg(F.min("tanggal").alias("awal"))
    kalender = rentang.select(
        "topik",
        F.explode(F.sequence(F.col("awal"), F.date_add(F.lit(batas), HORIZON))).alias("tanggal"))
    data = kalender.join(fakta, on=["topik", "tanggal"], how="left")

    w = Window.partitionBy("topik").orderBy("tanggal")
    data = data.withColumn("y", F.log1p("views"))
    for k in (7, 14, 21, 28):
        data = data.withColumn(f"lag{k}", F.lag("y", k).over(w))
    data = (data
            .withColumn("rata7", F.avg("y").over(w.rowsBetween(-13, -7)))
            .withColumn("rata28", F.avg("y").over(w.rowsBetween(-34, -7)))
            .withColumn("masa_depan", F.col("tanggal") > F.lit(batas)))
    # Semua fitur dibuat relatif terhadap level (rata-rata 28 hari yang berakhir 7 hari lalu)
    for k in (7, 14, 21, 28):
        data = data.withColumn(f"lag{k}_rel", F.col(f"lag{k}") - F.col("rata28"))
    data = (data.withColumn("rata7_rel", F.col("rata7") - F.col("rata28"))
            .withColumn("y_rel", F.col("y") - F.col("rata28")))
    data = tambah_kalender(data)
    lengkap = F.lit(True)
    for f in ["lag7", "lag14", "lag21", "lag28", "rata7", "rata28"]:
        lengkap = lengkap & F.col(f).isNotNull()
    return data.filter(lengkap).cache(), batas


def pipeline_model(regresor):
    return Pipeline(stages=[
        StringIndexer(inputCol="topik", outputCol="topik_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["topik_idx"], outputCols=["topik_vec"]),
        VectorAssembler(inputCols=FITUR + ["topik_vec"], outputCol="fitur"),
        regresor,
    ])


def daftar_model():
    return {
        "linear_regression": lambda: pipeline_model(
            LinearRegression(featuresCol="fitur", labelCol="y_rel", regParam=0.01)),
        "gbt": lambda: pipeline_model(
            GBTRegressor(featuresCol="fitur", labelCol="y_rel", maxDepth=5, maxIter=40,
                         stepSize=0.1, seed=42)),
    }


def prediksi(df, model_nama, model_fit=None):
    """Kembalikan (tanggal, topik, model, prediksi) dalam skala views asli."""
    if model_nama == "seasonal_naive":
        hasil = df.withColumn("pred_log", F.col("lag7"))
    else:
        # model memprediksi perubahan relatif -> kembalikan ke skala log: level + perubahan
        hasil = (model_fit.transform(df)
                 .withColumn("pred_log", F.col("rata28") + F.col("prediction")))
    return hasil.select(
        "tanggal", "topik", F.lit(model_nama).alias("model"),
        F.greatest(F.expm1("pred_log"), F.lit(0.0)).alias("prediksi"),
        F.col("views").alias("aktual"))


def walk_forward(data, batas):
    """Uji 8 minggu terakhir: latih dengan data sebelum minggu uji, prediksi minggu uji."""
    historis = data.filter(~F.col("masa_depan") & F.col("y").isNotNull())
    semua_uji = None
    for k in range(JUMLAH_FOLD, 0, -1):
        uji_awal = F.date_sub(F.lit(batas), HORIZON * k - 1)
        uji_akhir = F.date_sub(F.lit(batas), HORIZON * (k - 1))
        latih = historis.filter(F.col("tanggal") < uji_awal)
        uji = historis.filter((F.col("tanggal") >= uji_awal) & (F.col("tanggal") <= uji_akhir))
        hasil_fold = [prediksi(uji, "seasonal_naive")]
        for nama, buat in daftar_model().items():
            hasil_fold.append(prediksi(uji, nama, buat().fit(latih)))
        gabung = hasil_fold[0]
        for h in hasil_fold[1:]:
            gabung = gabung.unionByName(h)
        gabung = gabung.withColumn("fold", F.lit(JUMLAH_FOLD - k + 1))
        gabung = gabung.cache()
        gabung.count()   # jalankan sekarang, supaya log menunjukkan progres per fold
        print(f"   fold {JUMLAH_FOLD - k + 1}/{JUMLAH_FOLD} selesai")
        semua_uji = gabung if semua_uji is None else semua_uji.unionByName(gabung)
    return semua_uji


def evaluasi(uji):
    def metrik(df):
        return df.agg(
            (F.avg(F.when(F.col("aktual") > 0,
                          F.abs(F.col("prediksi") - F.col("aktual")) / F.col("aktual"))) * 100
             ).alias("mape"),
            F.sqrt(F.avg(F.pow(F.col("prediksi") - F.col("aktual"), 2))).alias("rmse"),
            F.avg(F.abs(F.col("prediksi") - F.col("aktual"))).alias("mae"),
            F.countDistinct("tanggal").alias("n_hari"))

    per_topik = metrik(uji.groupBy("topik", "model"))
    # Gabungan semua topik (tanpa 'semua' supaya tidak dobel)
    gabungan = metrik(uji.filter(F.col("topik") != "semua").groupBy("model")) \
        .withColumn("topik", F.lit("SEMUA_TOPIK"))
    hasil = per_topik.unionByName(gabungan)
    peringkat = Window.partitionBy("topik").orderBy(F.asc("mape"))
    return hasil.withColumn("terbaik", F.row_number().over(peringkat) == 1)


def main():
    mulai = time.time()
    spark = buat_spark()
    spark.sparkContext.setLogLevel("ERROR")
    jdbc_url = f"jdbc:postgresql://{wc.PG_HOST}:{wc.PG_PORT}/{wc.PG_DB}"
    db_props = {"user": wc.PG_USER, "password": wc.PG_PASSWORD,
                "driver": "org.postgresql.Driver", "batchsize": "10000"}

    data, batas = siapkan_data(spark, jdbc_url, db_props)
    print(f">> Baris siap latih: {data.filter(~F.col('masa_depan')).count():,} "
          f"| topik: {[r[0] for r in data.select('topik').distinct().collect()]}")

    # 1) Walk-forward evaluation
    print(f">> Walk-forward {JUMLAH_FOLD} minggu (3 model)...")
    uji = walk_forward(data, batas)
    nilai = evaluasi(uji).cache()

    # 2) Latih ulang dengan SEMUA data historis, prediksi 7 hari ke depan
    print(">> Melatih model akhir dengan seluruh data dan memprediksi 7 hari ke depan...")
    historis = data.filter(~F.col("masa_depan") & F.col("y").isNotNull())
    depan = data.filter(F.col("masa_depan"))
    hasil_depan = [prediksi(depan, "seasonal_naive")]
    model_gbt = None
    for nama, buat in daftar_model().items():
        fit = buat().fit(historis)
        if nama == "gbt":
            model_gbt = fit
        hasil_depan.append(prediksi(depan, nama, fit))
    masa_depan = hasil_depan[0]
    for h in hasil_depan[1:]:
        masa_depan = masa_depan.unionByName(h)

    forecast = (uji.withColumn("jenis", F.lit("uji"))
                .unionByName(masa_depan.withColumn("fold", F.lit(None).cast("int"))
                             .withColumn("jenis", F.lit("masa_depan"))))
    forecast = forecast.withColumn("aktual", F.col("aktual").cast("long"))

    # 3) Feature importance dari GBT
    label_topik = model_gbt.stages[0].labels
    nama_fitur = FITUR + [f"topik={t}" for t in label_topik[:-1]]   # OneHotEncoder dropLast
    importance = model_gbt.stages[-1].featureImportances.toArray().tolist()
    fi = spark.createDataFrame(
        [(n, float(v)) for n, v in zip(nama_fitur, importance)], ["fitur", "importance"])

    # 4) Simpan ke staging
    forecast.write.jdbc(jdbc_url, "staging_forecast_daily", mode="overwrite", properties=db_props)
    nilai.write.jdbc(jdbc_url, "staging_evaluasi_model", mode="overwrite", properties=db_props)
    fi.write.jdbc(jdbc_url, "staging_feature_importance", mode="overwrite", properties=db_props)

    # Ringkasan untuk log Airflow (bisa langsung di-screenshot untuk slide)
    print("\n>> [EVALUASI WALK-FORWARD] MAPE (%) per topik:")
    tabel = {}
    for r in nilai.collect():
        tabel.setdefault(r["topik"], {})[r["model"]] = r["mape"]
    print(f"   {'topik':<22}{'seasonal_naive':>16}{'linear_reg':>12}{'gbt':>10}")
    for topik in sorted(tabel):
        m = tabel[topik]
        print(f"   {topik:<22}{m.get('seasonal_naive', 0):>16.1f}"
              f"{m.get('linear_regression', 0):>12.1f}{m.get('gbt', 0):>10.1f}")
    print("\n>> Fitur paling berpengaruh (GBT):")
    for n, v in sorted(zip(nama_fitur, importance), key=lambda x: -x[1])[:8]:
        print(f"   {n:<22}{v:.3f}")
    print(f"\n>> [SUKSES] selesai dalam {time.time() - mulai:.0f} detik.")
    spark.stop()


if __name__ == "__main__":
    main()
