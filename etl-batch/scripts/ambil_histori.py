"""
EXTRACT HISTORI - Ambil pageviews HARIAN setiap artikel di peta topik sejak 2020.

Sumber: Wikimedia Analytics API (per-article, agent=user = pembaca manusia saja).
Satu permintaan API = seluruh histori harian satu artikel.

Cara kerja:
1. Baca daftar artikel dari data/reference/peta_topik.csv.
2. Artikel yang BELUM pernah diambil -> ambil histori lengkap (sejak 2020-01-01).
   Dikerjakan per kelompok 500 artikel, disimpan ke data/histori/raw/*.tsv.gz,
   lalu dicatat di data/histori/artikel_selesai.txt.
   Kalau terputus di tengah jalan, run berikutnya MELANJUTKAN dari artikel yang belum.
3. Kalau semua artikel sudah diambil (dan pakai --segarkan-jika-lengkap), cukup
   ambil 14 hari terakhir untuk semua artikel (penyegaran mingguan).
4. Total views seluruh Wikipedia Indonesia (topik 'semua') diambil terpisah
   lewat endpoint aggregate (1 permintaan).

Format file TSV: judul <TAB> tanggal (YYYY-MM-DD) <TAB> views

Cara pakai manual (di dalam container):
    python /opt/airflow/scripts/ambil_histori.py
    python /opt/airflow/scripts/ambil_histori.py --maks-artikel 200     # uji coba kecil
"""

import argparse
import csv
import gzip
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wiki_common as wc  # noqa: E402

UKURAN_BATCH = 500
JUMLAH_THREAD = 4
JEDA_PER_PERMINTAAN = 0.25      # per thread -> total sekitar 16 permintaan/detik
HARI_PENYEGARAN = 14
FILE_SEGAR_TERAKHIR = os.path.join(wc.FOLDER_HISTORI, "segar_terakhir.txt")

_lokal = threading.local()


def sesi():
    """Satu requests.Session per thread."""
    if not hasattr(_lokal, "sesi"):
        s = requests.Session()
        s.headers["User-Agent"] = wc.USER_AGENT
        _lokal.sesi = s
    return _lokal.sesi


def get_json(url, percobaan=5):
    """GET dengan jeda dan coba ulang kalau server sibuk (429/5xx)."""
    for i in range(percobaan):
        time.sleep(JEDA_PER_PERMINTAAN)
        try:
            resp = sesi().get(url, timeout=60)
        except requests.RequestException:
            time.sleep(2 ** i)
            continue
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code == 404:
            return {"items": []}     # artikel tanpa data views (baru/diganti nama)
        if resp.status_code in (429, 500, 502, 503, 504):
            time.sleep(2 ** i * 2)
            continue
        resp.raise_for_status()
    raise RuntimeError(f"Gagal setelah {percobaan} percobaan: {url}")


def ambil_artikel(judul, mulai, akhir):
    url = (f"{wc.ANALYTICS_API}/per-article/id.wikipedia.org/all-access/user/"
           f"{quote(judul, safe='')}/daily/{mulai}00/{akhir}00")
    items = get_json(url).get("items", [])
    return [(judul, f"{it['timestamp'][:4]}-{it['timestamp'][4:6]}-{it['timestamp'][6:8]}",
             it["views"]) for it in items]


def tulis_tsv(path, baris):
    sementara = path + ".part"
    with gzip.open(sementara, "wt", encoding="utf-8") as f:
        for judul, tanggal, views in baris:
            f.write(f"{judul}\t{tanggal}\t{views}\n")
    os.replace(sementara, path)


def baca_daftar_artikel():
    if not os.path.exists(wc.FILE_PETA_TOPIK):
        sys.exit("peta_topik.csv belum ada. Jalankan DAG wiki_peta_topik_mingguan dulu.")
    with open(wc.FILE_PETA_TOPIK, encoding="utf-8") as f:
        return sorted({r["judul"] for r in csv.DictReader(f)})


def baca_selesai():
    if not os.path.exists(wc.FILE_HISTORI_SELESAI):
        return set()
    with open(wc.FILE_HISTORI_SELESAI, encoding="utf-8") as f:
        return {baris.rstrip("\n") for baris in f if baris.strip()}


def proses_kelompok(daftar, mulai, akhir, awalan, catat_selesai):
    """Ambil histori untuk daftar artikel, per kelompok 500, dengan 4 thread."""
    stempel = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")   # sampai mikrodetik, unik
    total = len(daftar)
    t0 = time.time()
    for b in range(0, total, UKURAN_BATCH):
        kelompok = daftar[b:b + UKURAN_BATCH]
        with ThreadPoolExecutor(max_workers=JUMLAH_THREAD) as pool:
            hasil = list(pool.map(lambda j: ambil_artikel(j, mulai, akhir), kelompok))
        baris = [r for h in hasil for r in h]
        nama = f"{awalan}-{stempel}-{b // UKURAN_BATCH:05d}.tsv.gz"
        tulis_tsv(os.path.join(wc.FOLDER_HISTORI_RAW, nama), baris)
        if catat_selesai:
            with open(wc.FILE_HISTORI_SELESAI, "a", encoding="utf-8") as f:
                f.writelines(j + "\n" for j in kelompok)
        sudah = min(b + UKURAN_BATCH, total)
        laju = sudah / max(time.time() - t0, 1)
        sisa_menit = (total - sudah) / max(laju, 0.01) / 60
        print(f"   {sudah:,}/{total:,} artikel | {len(baris):,} baris di {nama} | "
              f"perkiraan sisa {sisa_menit:.0f} menit", flush=True)


def ambil_agregat(mulai, akhir):
    """Total views seluruh Wikipedia Indonesia per hari -> topik 'semua'."""
    url = (f"{wc.ANALYTICS_API}/aggregate/id.wikipedia.org/all-access/user/"
           f"daily/{mulai}00/{akhir}00")
    items = get_json(url).get("items", [])
    baris = [("__SEMUA__", f"{it['timestamp'][:4]}-{it['timestamp'][4:6]}-{it['timestamp'][6:8]}",
              it["views"]) for it in items]
    tulis_tsv(os.path.join(wc.FOLDER_HISTORI_RAW, "agregat-semua.tsv.gz"), baris)
    print(f">> Total harian idwiki: {len(baris):,} hari")


def perlu_disegarkan():
    if not os.path.exists(FILE_SEGAR_TERAKHIR):
        return True
    with open(FILE_SEGAR_TERAKHIR) as f:
        terakhir = datetime.strptime(f.read().strip(), "%Y%m%d")
    return datetime.now() - terakhir >= timedelta(days=6)


def main():
    parser = argparse.ArgumentParser(description="Ambil histori pageviews harian per artikel")
    parser.add_argument("--maks-artikel", type=int, default=0,
                        help="Batasi jumlah artikel baru per run (0 = semua). Untuk uji coba.")
    parser.add_argument("--segarkan-jika-lengkap", action="store_true",
                        help="Kalau semua artikel sudah diambil, ambil ulang 14 hari terakhir")
    args = parser.parse_args()

    os.makedirs(wc.FOLDER_HISTORI_RAW, exist_ok=True)
    # Data API harian biasanya lengkap untuk hari kemarin
    akhir = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y%m%d")

    ambil_agregat(wc.HISTORI_MULAI, akhir)

    semua = baca_daftar_artikel()
    selesai = baca_selesai()
    belum = [j for j in semua if j not in selesai]
    print(f">> Artikel di peta topik: {len(semua):,} | sudah diambil: {len(semua) - len(belum):,} "
          f"| belum: {len(belum):,}")

    if belum:
        if args.maks_artikel:
            belum = belum[:args.maks_artikel]
        print(f">> Mengambil histori lengkap {wc.HISTORI_MULAI} s.d. {akhir} "
              f"untuk {len(belum):,} artikel...")
        proses_kelompok(belum, wc.HISTORI_MULAI, akhir, "penuh", catat_selesai=True)
    elif args.segarkan_jika_lengkap and perlu_disegarkan():
        mulai = (datetime.now(timezone.utc) - timedelta(days=HARI_PENYEGARAN)).strftime("%Y%m%d")
        print(f">> Semua artikel lengkap. Menyegarkan {HARI_PENYEGARAN} hari terakhir "
              f"({mulai} s.d. {akhir}) untuk {len(semua):,} artikel...")
        proses_kelompok(semua, mulai, akhir, "segar", catat_selesai=False)
        with open(FILE_SEGAR_TERAKHIR, "w") as f:
            f.write(datetime.now().strftime("%Y%m%d"))
    else:
        print(">> Histori sudah lengkap dan masih segar. Tidak ada yang diambil.")


if __name__ == "__main__":
    main()
