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
3. Artikel yang SUDAH pernah diambil disegarkan seminggu sekali (pakai
   --segarkan-jika-lengkap): diambil ulang sejak sedikit sebelum penyegaran terakhir
   (minimal 14 hari terakhir). Penyegaran tetap jalan walaupun minggu itu ada artikel
   baru dari peta topik, supaya data artikel lama tidak berhenti di satu tanggal.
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
HARI_PENYEGARAN = 14            # minimal hari yang diambil ulang saat penyegaran
HARI_TUMPANG = 3                # mundur beberapa hari dari penyegaran terakhir (jaga-jaga)
HARI_TANPA_CATATAN = 45         # kalau belum pernah disegarkan, ambil ulang 45 hari terakhir
FILE_SEGAR_TERAKHIR = os.path.join(wc.FOLDER_HISTORI, "segar_terakhir.txt")
FILE_SEGAR_PROSES = os.path.join(wc.FOLDER_HISTORI, "segar_proses.txt")   # catatan penyegaran yang belum tuntas
BATAS_GAGAL = 0.01              # penyegaran tetap dianggap berhasil kalau artikel yang gagal < 1%

_lokal = threading.local()


def sesi():
    """Satu requests.Session per thread."""
    if not hasattr(_lokal, "sesi"):
        s = requests.Session()
        s.headers["User-Agent"] = wc.USER_AGENT
        _lokal.sesi = s
    return _lokal.sesi


def get_json(url, percobaan=7):
    """GET dengan jeda dan coba ulang kalau koneksi putus atau server sibuk (429/5xx)."""
    for i in range(percobaan):
        time.sleep(JEDA_PER_PERMINTAAN)
        try:
            resp = sesi().get(url, timeout=60)
        except requests.RequestException:
            time.sleep(min(2 ** i * 2, 60))
            continue
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code == 404:
            return {"items": []}     # artikel tanpa data views (baru/diganti nama)
        if resp.status_code in (429, 500, 502, 503, 504):
            time.sleep(min(2 ** i * 2, 60))
            continue
        resp.raise_for_status()
    raise RuntimeError(f"Gagal setelah {percobaan} percobaan: {url}")


def ambil_artikel(judul, mulai, akhir):
    url = (f"{wc.ANALYTICS_API}/per-article/id.wikipedia.org/all-access/user/"
           f"{quote(judul, safe='')}/daily/{mulai}00/{akhir}00")
    items = get_json(url).get("items", [])
    return [(judul, f"{it['timestamp'][:4]}-{it['timestamp'][4:6]}-{it['timestamp'][6:8]}",
             it["views"]) for it in items]


def ambil_artikel_aman(judul, mulai, akhir):
    """Seperti ambil_artikel, tapi kalau tetap gagal hasilnya None (tidak menghentikan semuanya)."""
    try:
        return ambil_artikel(judul, mulai, akhir)
    except (RuntimeError, requests.RequestException, ValueError) as e:
        print(f"   [lewati] {judul}: {e}", flush=True)
        return None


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


def proses_kelompok(daftar, mulai, akhir, awalan, catat_selesai, file_catatan=None):
    """Ambil histori untuk daftar artikel, per kelompok 500, dengan 4 thread.

    Artikel yang tetap gagal setelah dicoba berkali-kali dilewati (tidak menghentikan
    seluruh proses) dan dikembalikan sebagai daftar supaya bisa dicoba lagi.
    """
    stempel = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")   # sampai mikrodetik, unik
    total = len(daftar)
    t0 = time.time()
    gagal = []
    for b in range(0, total, UKURAN_BATCH):
        kelompok = daftar[b:b + UKURAN_BATCH]
        with ThreadPoolExecutor(max_workers=JUMLAH_THREAD) as pool:
            hasil = list(pool.map(lambda j: ambil_artikel_aman(j, mulai, akhir), kelompok))
        berhasil = [j for j, h in zip(kelompok, hasil) if h is not None]
        gagal += [j for j, h in zip(kelompok, hasil) if h is None]
        baris = [r for h in hasil if h for r in h]
        nama = f"{awalan}-{stempel}-{b // UKURAN_BATCH:05d}.tsv.gz"
        tulis_tsv(os.path.join(wc.FOLDER_HISTORI_RAW, nama), baris)
        # hanya artikel yang berhasil yang dicatat, supaya yang gagal diambil lagi nanti
        if catat_selesai:
            with open(wc.FILE_HISTORI_SELESAI, "a", encoding="utf-8") as f:
                f.writelines(j + "\n" for j in berhasil)
        if file_catatan:
            with open(file_catatan, "a", encoding="utf-8") as f:
                f.writelines(j + "\n" for j in berhasil)
        sudah = min(b + UKURAN_BATCH, total)
        laju = sudah / max(time.time() - t0, 1)
        sisa_menit = (total - sudah) / max(laju, 0.01) / 60
        print(f"   {sudah:,}/{total:,} artikel | {len(baris):,} baris di {nama} | "
              f"perkiraan sisa {sisa_menit:.0f} menit", flush=True)
    return gagal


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


def awal_penyegaran():
    """Tanggal mulai penyegaran: cukup jauh ke belakang supaya minggu yang terlewat ikut tertutup."""
    sekarang = datetime.now(timezone.utc).replace(tzinfo=None)
    mulai = sekarang - timedelta(days=HARI_PENYEGARAN)
    if os.path.exists(FILE_SEGAR_TERAKHIR):
        with open(FILE_SEGAR_TERAKHIR) as f:
            terakhir = datetime.strptime(f.read().strip(), "%Y%m%d")
        mulai = min(mulai, terakhir - timedelta(days=HARI_TUMPANG))
    else:
        mulai = sekarang - timedelta(days=HARI_TANPA_CATATAN)
    return mulai.strftime("%Y%m%d")


def baca_proses_segar():
    """Penyegaran yang sempat terhenti: (tanggal mulai, artikel yang sudah beres) atau (None, kosong)."""
    if not os.path.exists(FILE_SEGAR_PROSES):
        return None, set()
    with open(FILE_SEGAR_PROSES, encoding="utf-8") as f:
        baris = [b.rstrip("\n") for b in f if b.strip()]
    if not baris:
        return None, set()
    return baris[0], set(baris[1:])


def segarkan(lama, akhir):
    """Ambil ulang data terbaru artikel lama. Bisa dilanjutkan kalau sempat terhenti."""
    mulai, sudah = baca_proses_segar()
    if mulai:
        print(f">> Melanjutkan penyegaran yang sempat terhenti ({len(sudah):,} artikel sudah beres).")
    else:
        mulai = awal_penyegaran()
        with open(FILE_SEGAR_PROSES, "w", encoding="utf-8") as f:
            f.write(mulai + "\n")
    sisa = [j for j in lama if j not in sudah]
    print(f">> Menyegarkan artikel lama ({mulai} s.d. {akhir}) untuk {len(sisa):,} artikel...")
    gagal = proses_kelompok(sisa, mulai, akhir, "segar", catat_selesai=False,
                            file_catatan=FILE_SEGAR_PROSES)
    if gagal:
        print(f">> {len(gagal):,} artikel gagal. Tunggu 1 menit lalu coba sekali lagi...", flush=True)
        time.sleep(60)
        gagal = proses_kelompok(gagal, mulai, akhir, "segar", catat_selesai=False,
                                file_catatan=FILE_SEGAR_PROSES)
    if len(gagal) > BATAS_GAGAL * len(lama):
        sys.exit(f"Terlalu banyak artikel gagal ({len(gagal):,}). Kemungkinan internet atau API "
                 f"bermasalah. Jalankan ulang nanti: artikel yang sudah beres tidak diulang.")
    if gagal:
        print(f">> [PERINGATAN] {len(gagal):,} artikel tetap gagal dan dilewati: {gagal[:10]}")
    with open(FILE_SEGAR_TERAKHIR, "w") as f:
        f.write(datetime.now().strftime("%Y%m%d"))
    os.remove(FILE_SEGAR_PROSES)
    print(">> Penyegaran selesai.")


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

    # artikel lama = sudah pernah diambil sebelum run ini (dihitung SEBELUM artikel baru diambil)
    lama = [j for j in semua if j in selesai]

    # 1) artikel baru dari peta topik: ambil histori lengkap sejak 2020
    if belum:
        if args.maks_artikel:
            belum = belum[:args.maks_artikel]
        print(f">> Mengambil histori lengkap {wc.HISTORI_MULAI} s.d. {akhir} "
              f"untuk {len(belum):,} artikel baru...")
        gagal = proses_kelompok(belum, wc.HISTORI_MULAI, akhir, "penuh", catat_selesai=True)
        if gagal:
            print(f">> {len(gagal):,} artikel baru gagal, akan dicoba lagi di run berikutnya.")

    # 2) artikel lama: tetap disegarkan, walaupun minggu ini ada artikel baru
    if args.segarkan_jika_lengkap and lama and (perlu_disegarkan() or os.path.exists(FILE_SEGAR_PROSES)):
        segarkan(lama, akhir)
    elif not belum:
        print(">> Histori sudah lengkap dan masih segar. Tidak ada yang diambil.")


if __name__ == "__main__":
    main()
