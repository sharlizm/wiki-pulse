"""
DAG FORECASTING: histori harian sejak 2020 -> model Spark MLlib -> prediksi 7 hari.

Urutan task:
  siapkan_spark_pool        pastikan antrian Spark (1 slot) ada
        |
  create_warehouse_tables   pastikan tabel ada (termasuk tabel forecast)
        |
  siapkan_peta_topik        pastikan peta_topik.csv ada
        |
  ambil_histori             run pertama: ambil histori semua artikel sejak 2020 (lama,
        |                   bisa 20-60 menit, dan bisa dilanjutkan kalau terputus)
        |                   run berikutnya: cukup segarkan 14 hari terakhir
  spark_histori_etl         histori per artikel -> total per topik per hari (staging)
        |
  upsert_harian             staging -> fact_topik_daily
        |
  spark_forecast            walk-forward 8 minggu + prediksi 7 hari (MLlib)
        |
  simpan_hasil_model        staging -> mart_forecast_daily, mart_evaluasi_model,
        |                   mart_feature_importance
  sinkron_cloud             kirim hasil harian dan forecast ke database cloud (Neon)

Jadwal: seminggu sekali (Senin dini hari WIB). Run pertama dijalankan manual (Trigger).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from wiki_airflow_util import SPARK_POOL, pastikan_spark_pool

POSTGRES_CONN_ID = "postgres_wiki_conn"
SCRIPTS = "/opt/airflow/scripts"

with DAG(
    dag_id="wiki_histori_forecast",
    description="Histori harian per topik sejak 2020 + forecasting 7 hari (Spark MLlib)",
    default_args={"owner": "kelompok8", "retries": 1, "retry_delay": timedelta(minutes=10)},
    start_date=datetime(2026, 12, 1),
    schedule_interval="0 18 * * 0",     # Minggu 18:00 UTC = Senin 01:00 WIB
    catchup=False,
    max_active_runs=1,
    template_searchpath=["/opt/airflow/sql"],
    tags=["wiki", "forecast", "mllib", "pyspark"],
) as dag:

    siapkan_pool = PythonOperator(
        task_id="siapkan_spark_pool",
        python_callable=pastikan_spark_pool,
    )

    create_tables = SQLExecuteQueryOperator(
        task_id="create_warehouse_tables",
        conn_id=POSTGRES_CONN_ID,
        sql="init_wiki.sql",
    )

    siapkan_peta_topik = BashOperator(
        task_id="siapkan_peta_topik",
        bash_command=f"python {SCRIPTS}/bangun_peta_topik.py --jika-belum-ada",
        execution_timeout=timedelta(minutes=30),
    )

    ambil_histori = BashOperator(
        task_id="ambil_histori",
        bash_command=f"python {SCRIPTS}/ambil_histori.py --segarkan-jika-lengkap",
        execution_timeout=timedelta(hours=3),
    )

    spark_histori_etl = BashOperator(
        task_id="spark_histori_etl",
        bash_command=f"python {SCRIPTS}/spark_histori_etl.py",
        execution_timeout=timedelta(hours=1),
        pool=SPARK_POOL,
    )

    upsert_harian = SQLExecuteQueryOperator(
        task_id="upsert_harian",
        conn_id=POSTGRES_CONN_ID,
        sql="upsert_daily.sql",
    )

    spark_forecast = BashOperator(
        task_id="spark_forecast",
        bash_command=f"python {SCRIPTS}/spark_forecast.py",
        execution_timeout=timedelta(hours=1),
        pool=SPARK_POOL,
    )

    simpan_hasil_model = SQLExecuteQueryOperator(
        task_id="simpan_hasil_model",
        conn_id=POSTGRES_CONN_ID,
        sql="upsert_forecast.sql",
    )

    sinkron_cloud = BashOperator(
        task_id="sinkron_cloud",
        bash_command=f"python {SCRIPTS}/sinkron_cloud.py --jenis harian",
        execution_timeout=timedelta(minutes=15),
        retries=2,
    )

    (siapkan_pool >> create_tables >> siapkan_peta_topik >> ambil_histori >> spark_histori_etl
     >> upsert_harian >> spark_forecast >> simpan_hasil_model >> sinkron_cloud)
