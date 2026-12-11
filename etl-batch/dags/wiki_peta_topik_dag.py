"""
DAG PENDUKUNG: bangun ulang peta artikel -> topik seminggu sekali.

Kategori Wikipedia terus bertambah (artikel baru, subkategori baru), jadi peta topik
diperbarui tiap minggu. Bisa juga dijalankan manual dari UI Airflow (tombol Trigger)
setelah mengubah data/reference/topik.json.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG(
    dag_id="wiki_peta_topik_mingguan",
    description="Bangun ulang peta artikel Wikipedia Indonesia -> topik",
    default_args={"owner": "kelompok8", "retries": 1, "retry_delay": timedelta(minutes=10)},
    start_date=datetime(2026, 12, 1),
    schedule_interval="@weekly",
    catchup=False,
    max_active_runs=1,
    template_searchpath=["/opt/airflow/sql"],
    tags=["wiki", "referensi"],
) as dag:

    create_tables = SQLExecuteQueryOperator(
        task_id="create_warehouse_tables",
        conn_id="postgres_wiki_conn",
        sql="init_wiki.sql",
    )

    bangun_peta = BashOperator(
        task_id="bangun_peta_topik",
        bash_command="python /opt/airflow/scripts/bangun_peta_topik.py",
        execution_timeout=timedelta(minutes=45),
    )

    create_tables >> bangun_peta
