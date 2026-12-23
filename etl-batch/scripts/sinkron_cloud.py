"""
Kirim tabel hasil olahan dari PostgreSQL lokal ke PostgreSQL cloud (Neon),
supaya dashboard di Streamlit Community Cloud ikut berubah setiap ada data baru.

Dipanggil sebagai task terakhir di DAG:
  wiki_pageviews_hourly  -> python sinkron_cloud.py --jenis per_jam
  wiki_histori_forecast  -> python sinkron_cloud.py --jenis harian

Alamat database cloud dibaca dari env WIKI_CLOUD_DB_URL (diisi lewat file etl-batch/.env,
tidak ikut ke GitHub). Kalau env itu kosong, script ini tidak melakukan apa-apa,
jadi pipeline tetap jalan normal di laptop yang belum memakai cloud.

Yang dikirim (hanya yang dibaca dashboard, supaya muat di kuota gratis Neon):
  per jam : etl_log (semua), mart_topik_hourly dan mart_lonjakan_hourly (7 hari terakhir),
            fact_artikel_hourly (7 hari terakhir, 500 artikel teratas per jam
            + 5 teratas tiap topik),
            dim_artikel_topik (diganti seluruhnya, hanya kalau peta topik berubah)
  harian  : fact_topik_daily, mart_forecast_daily, mart_evaluasi_model,
            mart_feature_importance (diganti seluruhnya)
"""

import argparse
import io
import os
import sys
from datetime import timedelta
from pathlib import Path

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
import wiki_common as wc  # noqa: E402

FILE_SKEMA = Path(__file__).resolve().parent.parent / "sql" / "init_wiki.sql"
JENDELA_JAM = 168     # jam terakhir yang disimpan di cloud (7 hari, sesuai panel riwayat lonjakan)
SEGARKAN_JAM = 6      # jam terakhir yang selalu dikirim ulang (kalau ada revisi)
TOP_N_JAM = 500
TOP_N_TOPIK = 5

TABEL_JENDELA = ["mart_topik_hourly", "mart_lonjakan_hourly", "fact_artikel_hourly"]
TABEL_HARIAN = ["fact_topik_daily", "mart_forecast_daily", "mart_evaluasi_model",
                "mart_feature_importance"]


def kolom_biasa(cur, tabel):
    """Kolom yang bisa diisi (kolom GENERATED seperti jam_wib dihitung sendiri oleh database)."""
    cur.execute("""SELECT column_name FROM information_schema.columns
                   WHERE table_schema = 'public' AND table_name = %s AND is_generated = 'NEVER'
                   ORDER BY ordinal_position""", (tabel,))
    return [r[0] for r in cur.fetchall()]


def salin(lokal, cloud, tabel, kolom, select_sql):
    """Salin hasil SELECT di database lokal ke tabel cloud lewat COPY (cepat untuk ribuan baris)."""
    buf = io.StringIO()
    with lokal.cursor() as cur:
        cur.copy_expert(f"COPY ({select_sql}) TO STDOUT WITH CSV", buf)
    buf.seek(0)
    daftar = ", ".join(kolom)
    with cloud.cursor() as cur:
        cur.copy_expert(f"COPY {tabel} ({daftar}) FROM STDIN WITH CSV", buf)
        return cur.rowcount


def sinkron_penuh(lokal, cloud, tabel):
    with lokal.cursor() as cur:
        kolom = kolom_biasa(cur, tabel)
    with cloud.cursor() as cur:
        cur.execute(f"DELETE FROM {tabel}")
    n = salin(lokal, cloud, tabel, kolom, f"SELECT {', '.join(kolom)} FROM {tabel}")
    print(f">> {tabel}: {n} baris (diganti seluruhnya)")


def sinkron_jendela(lokal, cloud, tabel, jam_akhir):
    batas_buang = jam_akhir - timedelta(hours=JENDELA_JAM)
    batas_segar = jam_akhir - timedelta(hours=SEGARKAN_JAM)
    with lokal.cursor() as cur:
        kolom = kolom_biasa(cur, tabel)
        cur.execute(f"SELECT DISTINCT jam_utc FROM {tabel} WHERE jam_utc > %s", (batas_buang,))
        jam_lokal = {r[0] for r in cur.fetchall()}
    with cloud.cursor() as cur:
        cur.execute(f"SELECT DISTINCT jam_utc FROM {tabel} WHERE jam_utc > %s", (batas_buang,))
        jam_cloud = {r[0] for r in cur.fetchall()}
    # jam yang belum ada di cloud (termasuk jam yang dikejar setelah laptop sleep)
    # + beberapa jam terakhir yang dikirim ulang
    kirim = sorted(j for j in jam_lokal if j not in jam_cloud or j >= batas_segar)

    with cloud.cursor() as cur:
        cur.execute(f"DELETE FROM {tabel} WHERE jam_utc <= %s", (batas_buang,))
        terbuang = cur.rowcount
        if kirim:
            cur.execute(f"DELETE FROM {tabel} WHERE jam_utc = ANY(%s)", (kirim,))
    if not kirim:
        print(f">> {tabel}: sudah sama, tidak ada jam baru (dibuang {terbuang} baris lama)")
        return

    daftar = ", ".join(kolom)
    with lokal.cursor() as cur:
        if tabel == "fact_artikel_hourly":
            pilih = cur.mogrify(f"""
                SELECT {daftar} FROM (
                  SELECT *,
                    row_number() OVER (PARTITION BY jam_utc ORDER BY views DESC) AS r_jam,
                    row_number() OVER (PARTITION BY jam_utc, topik ORDER BY views DESC) AS r_topik
                  FROM fact_artikel_hourly WHERE jam_utc = ANY(%s)
                ) x WHERE r_jam <= %s OR r_topik <= %s""", (kirim, TOP_N_JAM, TOP_N_TOPIK)).decode()
        else:
            pilih = cur.mogrify(f"SELECT {daftar} FROM {tabel} WHERE jam_utc = ANY(%s)", (kirim,)).decode()
    n = salin(lokal, cloud, tabel, kolom, pilih)
    print(f">> {tabel}: {len(kirim)} jam dikirim ({n} baris), dibuang {terbuang} baris lebih dari {JENDELA_JAM} jam")


def sidik_peta(conn):
    """Ringkasan isi dim_artikel_topik (jumlah baris + hash) untuk tahu apakah peta topik berubah."""
    with conn.cursor() as cur:
        cur.execute("""SELECT COUNT(*), md5(COALESCE(string_agg(judul || '|' || topik || '|' ||
                              COALESCE(kategori_asal, ''), ',' ORDER BY judul), ''))
                       FROM dim_artikel_topik""")
        return cur.fetchone()


def sinkron_peta_topik(lokal, cloud):
    """Peta topik hanya berubah seminggu sekali, jadi dikirim ulang hanya kalau isinya berbeda."""
    if sidik_peta(lokal) == sidik_peta(cloud):
        print(">> dim_artikel_topik: sudah sama")
        return
    sinkron_penuh(lokal, cloud, "dim_artikel_topik")


def tabel_kosong(cloud, tabel):
    with cloud.cursor() as cur:
        cur.execute(f"SELECT NOT EXISTS (SELECT 1 FROM {tabel})")
        return cur.fetchone()[0]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jenis", choices=["per_jam", "harian"], default="per_jam")
    args = parser.parse_args()

    url = os.environ.get("WIKI_CLOUD_DB_URL", "").strip()
    if not url:
        print(">> WIKI_CLOUD_DB_URL kosong: sinkron ke cloud dilewati (dashboard lokal tetap jalan).")
        return

    lokal = wc.koneksi_pg()
    cloud = psycopg2.connect(url, connect_timeout=30)
    try:
        # pastikan tabel di cloud ada (skema sama persis dengan lokal)
        with cloud.cursor() as cur:
            cur.execute(FILE_SKEMA.read_text(encoding="utf-8"))
        cloud.commit()

        if args.jenis == "per_jam":
            with lokal.cursor() as cur:
                cur.execute("SELECT MAX(jam_utc) FROM mart_topik_hourly")
                jam_akhir = cur.fetchone()[0]
            if jam_akhir is None:
                print(">> Belum ada data per jam di lokal.")
            else:
                for tabel in TABEL_JENDELA:
                    sinkron_jendela(lokal, cloud, tabel, jam_akhir)
                sinkron_penuh(lokal, cloud, "etl_log")
            sinkron_peta_topik(lokal, cloud)
            # kirim juga hasil forecast kalau di cloud belum ada (misalnya pertama kali)
            if tabel_kosong(cloud, "mart_evaluasi_model"):
                print(">> Hasil forecast belum ada di cloud, ikut dikirim sekarang.")
                for tabel in TABEL_HARIAN:
                    sinkron_penuh(lokal, cloud, tabel)
        else:
            for tabel in TABEL_HARIAN:
                sinkron_penuh(lokal, cloud, tabel)

        cloud.commit()     # satu transaksi: dashboard tidak pernah melihat data setengah jadi
        print(">> Sinkron ke cloud selesai.")
    except Exception:
        cloud.rollback()
        raise
    finally:
        lokal.close()
        cloud.close()


if __name__ == "__main__":
    main()
