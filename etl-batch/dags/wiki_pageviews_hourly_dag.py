"""
DAG UTAMA: ETL batch pageviews Wikipedia Indonesia, dijalankan setiap jam.

Urutan task:
  siapkan_spark_pool        pastikan antrian Spark (1 slot) ada
        |
  create_warehouse_tables   pastikan tabel warehouse ada
        |
  siapkan_peta_topik        bangun peta artikel->topik kalau belum ada
        |
  unduh_dan_cek_input       unduh file per jam yang belum diproses + cek formatnya
        |                   (kalau tidak ada file baru, task setelahnya dilewati)
  pyspark_transform         saring idwiki, petakan topik, agregasi -> staging + Parquet
        |
  upsert_warehouse          staging -> fact_artikel_hourly, mart_topik_hourly, etl_log
        |
  hitung_lonjakan           skor lonjakan per topik -> mart_lonjakan_hourly
        |
  bersihkan_file_mentah     hapus file .gz yang sudah diproses (hemat disk)
        |
  sinkron_cloud             kirim tabel hasil ke database cloud (Neon) untuk dashboard publik
                            (dilewati kalau WIKI_CLOUD_DB_URL kosong)
"""

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

sys.path.insert(0, "/opt/airflow/scripts")

from wiki_airflow_util import SPARK_POOL, pastikan_spark_pool  # noqa: E402

POSTGRES_CONN_ID = "postgres_wiki_conn"   # didaftarkan lewat env di docker-compose.yml
SCRIPTS = "/opt/airflow/scripts"

default_args = {
    "owner": "kelompok8",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def jalankan_unduh():
    import unduh_pageviews
    return unduh_pageviews.untuk_airflow()


def bersihkan_file_mentah():
    """Hapus file .gz yang tercatat di staging_etl_log (artinya sudah sukses diproses)."""
    import wiki_common as wc
    conn = wc.koneksi_pg()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT nama_file FROM staging_etl_log")
            selesai = [r[0] for r in cur.fetchall()]
    finally:
        conn.close()
    for nama in selesai:
        path = os.path.join(wc.FOLDER_RAW, nama)
        if os.path.exists(path):
            os.remove(path)
            print(f">> Dihapus: {nama}")


with DAG(
    dag_id="wiki_pageviews_hourly",
    description="ETL batch per jam: pageviews Wikipedia Indonesia -> topik -> lonjakan",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule_interval="@hourly",
    catchup=False,          # jam yang terlewat ditangani sendiri oleh unduh_pageviews.py
    max_active_runs=1,      # 1 run saja dalam satu waktu (staging tidak bentrok)
    template_searchpath=["/opt/airflow/sql"],
    tags=["wiki", "pageviews", "pyspark", "postgres"],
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

    unduh_dan_cek_input = ShortCircuitOperator(
        task_id="unduh_dan_cek_input",
        python_callable=jalankan_unduh,
        execution_timeout=timedelta(minutes=20),
    )

    pyspark_transform = BashOperator(
        task_id="pyspark_transform",
        bash_command=f"python {SCRIPTS}/spark_pageviews_etl.py",
        execution_timeout=timedelta(minutes=45),
        pool=SPARK_POOL,            # antre kalau ada job Spark lain yang sedang jalan
    )

    upsert_warehouse = SQLExecuteQueryOperator(
        task_id="upsert_warehouse",
        conn_id=POSTGRES_CONN_ID,
        sql="upsert_hourly.sql",
    )

    hitung_lonjakan = SQLExecuteQueryOperator(
        task_id="hitung_lonjakan",
        conn_id=POSTGRES_CONN_ID,
        sql="hitung_lonjakan.sql",
    )

    bersihkan = PythonOperator(
        task_id="bersihkan_file_mentah",
        python_callable=bersihkan_file_mentah,
    )

    sinkron_cloud = BashOperator(
        task_id="sinkron_cloud",
        bash_command=f"python {SCRIPTS}/sinkron_cloud.py --jenis per_jam",
        execution_timeout=timedelta(minutes=15),
        retries=2,
    )

    (siapkan_pool >> create_tables >> siapkan_peta_topik >> unduh_dan_cek_input >> pyspark_transform
     >> upsert_warehouse >> hitung_lonjakan >> bersihkan >> sinkron_cloud)
