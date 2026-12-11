"""
Fungsi bantu bersama untuk DAG Wiki Pulse.

spark_pool: antrian dengan 1 slot. Semua task Spark memakai pool ini, sehingga hanya
SATU job Spark yang berjalan dalam satu waktu. Ini mencegah laptop kehabisan RAM kalau
DAG per jam dan DAG forecast kebetulan berjalan bersamaan (job lain menunggu giliran).
"""

SPARK_POOL = "spark_pool"


def pastikan_spark_pool():
    from airflow.models import Pool
    Pool.create_or_update_pool(
        name=SPARK_POOL,
        slots=1,
        description="Hanya 1 job Spark dalam satu waktu (hemat RAM laptop)",
        include_deferred=False,
    )
    print(f">> Pool '{SPARK_POOL}' siap (1 slot).")
