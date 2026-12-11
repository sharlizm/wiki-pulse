"""
TAHAP 2 - Membangun peta topik: artikel Wikipedia Indonesia -> topik.

Cara kerja:
1. Baca data/reference/topik.json (daftar topik + kategori akar + pola judul).
2. Untuk tiap kategori akar, ambil anggota kategorinya lewat MediaWiki API,
   termasuk subkategori sampai kedalaman tertentu.
3. Kalau satu artikel masuk beberapa topik, dipakai topik dengan prioritas
   tertinggi (urutan di topik.json).
4. Simpan ke data/reference/peta_topik.csv, lalu (opsional) muat ke tabel
   dim_artikel_topik di PostgreSQL.

Pola judul (regex) TIDAK dipakai di sini. Pola itu dipakai Spark sebagai cadangan
untuk artikel baru yang belum masuk kategori mana pun (misalnya "Banjir_Jakarta_2026").

Cara pakai:
    python bangun_peta_topik.py                    # bangun ulang + muat ke database
    python bangun_peta_topik.py --jika-belum-ada   # lewati kalau peta_topik.csv sudah ada
    python bangun_peta_topik.py --tanpa-db         # hanya tulis CSV
"""

import argparse
import csv
import json
import os
import sys
import time
from collections import deque

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wiki_common as wc  # noqa: E402


def anggota_kategori(sesi, nama_kategori):
    """Ambil semua anggota satu kategori: artikel (ns 0) dan subkategori (ns 14)."""
    artikel, subkategori = [], []
    params = {
        "action": "query", "format": "json", "list": "categorymembers",
        "cmtitle": f"Kategori:{nama_kategori}", "cmnamespace": "0|14",
        "cmlimit": "500",
    }
    while True:
        resp = sesi.get(wc.MEDIAWIKI_API, params=params, timeout=60)
        resp.raise_for_status()
        data = resp.json()
        for m in data.get("query", {}).get("categorymembers", []):
            if m["ns"] == 0:
                artikel.append(m["title"].replace(" ", "_"))
            elif m["ns"] == 14:
                subkategori.append(m["title"].split(":", 1)[1])
        if "continue" not in data:
            break
        params.update(data["continue"])
        time.sleep(0.1)  # sopan ke server Wikimedia
    return artikel, subkategori


def kategori_ada(sesi, nama_kategori):
    params = {"action": "query", "format": "json", "titles": f"Kategori:{nama_kategori}"}
    data = sesi.get(wc.MEDIAWIKI_API, params=params, timeout=60).json()
    halaman = data.get("query", {}).get("pages", {})
    return all("missing" not in p for p in halaman.values())


def telusuri(sesi, akar, kedalaman, maks_artikel):
    """BFS dari kategori akar sampai kedalaman tertentu. Kembalikan {judul: kategori_asal}."""
    hasil = {}
    sudah = {akar}
    antrian = deque([(akar, 0)])
    while antrian and len(hasil) < maks_artikel:
        kategori, level = antrian.popleft()
        artikel, subkategori = anggota_kategori(sesi, kategori)
        for judul in artikel:
            hasil.setdefault(judul, kategori)
            if len(hasil) >= maks_artikel:
                break
        if level < kedalaman:
            for sub in subkategori:
                if sub not in sudah:
                    sudah.add(sub)
                    antrian.append((sub, level + 1))
    return hasil


def bangun_peta(config):
    sesi = requests.Session()
    sesi.headers["User-Agent"] = wc.USER_AGENT
    kedalaman_default = config.get("kedalaman_default", 1)
    maks = config.get("maks_artikel_per_kategori", 3000)

    peta = {}        # judul -> (topik, kategori_asal)
    ringkasan = []
    for prioritas, topik in enumerate(config["topik"], start=1):
        kode = topik["kode"]
        jumlah_baru = 0
        for kat in topik["kategori"]:
            nama = kat["nama"]
            if not kategori_ada(sesi, nama):
                print(f"  [PERINGATAN] Kategori tidak ditemukan, dilewati: Kategori:{nama}")
                continue
            hasil = telusuri(sesi, nama, kat.get("kedalaman", kedalaman_default), maks)
            for judul, asal in hasil.items():
                if judul not in peta:          # topik prioritas lebih tinggi menang
                    peta[judul] = (kode, asal, prioritas)
                    jumlah_baru += 1
            print(f"  [{kode}] Kategori:{nama} -> {len(hasil):,} artikel")
        ringkasan.append((kode, jumlah_baru))
    return peta, ringkasan


def tulis_csv(peta):
    os.makedirs(wc.FOLDER_REFERENCE, exist_ok=True)
    sementara = wc.FILE_PETA_TOPIK + ".tmp"
    with open(sementara, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["judul", "topik", "kategori_asal"])
        for judul in sorted(peta):
            kode, asal, _ = peta[judul]
            w.writerow([judul, kode, asal])
    os.replace(sementara, wc.FILE_PETA_TOPIK)


def muat_ke_db(peta):
    """Ganti isi dim_artikel_topik dalam satu transaksi (aman kalau gagal di tengah)."""
    from psycopg2.extras import execute_values
    conn = wc.koneksi_pg()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("TRUNCATE dim_artikel_topik")
            execute_values(
                cur,
                "INSERT INTO dim_artikel_topik (judul, topik, kategori_asal) VALUES %s",
                [(j, v[0], v[1]) for j, v in peta.items()],
                page_size=5000,
            )
    finally:
        conn.close()


def jumlah_baris_dim():
    conn = wc.koneksi_pg()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM dim_artikel_topik")
            return cur.fetchone()[0]
    finally:
        conn.close()


def muat_csv_ke_db():
    """Muat ulang dim_artikel_topik dari CSV yang sudah ada (tanpa memanggil API)."""
    peta = {}
    with open(wc.FILE_PETA_TOPIK, encoding="utf-8") as f:
        for baris in csv.DictReader(f):
            peta[baris["judul"]] = (baris["topik"], baris["kategori_asal"], 0)
    muat_ke_db(peta)
    return len(peta)


def main():
    parser = argparse.ArgumentParser(description="Bangun peta artikel -> topik")
    parser.add_argument("--jika-belum-ada", action="store_true",
                        help="Lewati pemanggilan API kalau peta_topik.csv sudah ada")
    parser.add_argument("--tanpa-db", action="store_true",
                        help="Hanya tulis CSV, jangan muat ke PostgreSQL")
    args = parser.parse_args()

    if args.jika_belum_ada and os.path.exists(wc.FILE_PETA_TOPIK):
        print(f">> peta_topik.csv sudah ada, tidak dibangun ulang: {wc.FILE_PETA_TOPIK}")
        if not args.tanpa_db and jumlah_baris_dim() == 0:
            n = muat_csv_ke_db()
            print(f">> Tabel dim_artikel_topik masih kosong, {n:,} baris dimuat dari CSV")
        return

    with open(wc.FILE_TOPIK, encoding="utf-8") as f:
        config = json.load(f)

    print(">> Membangun peta topik dari kategori Wikipedia Indonesia...")
    mulai = time.time()
    peta, ringkasan = bangun_peta(config)
    tulis_csv(peta)
    print(f"\n>> Selesai dalam {time.time() - mulai:.0f} detik. Total artikel: {len(peta):,}")
    for kode, n in ringkasan:
        print(f"   {kode:<22} {n:>7,} artikel")

    if not args.tanpa_db:
        muat_ke_db(peta)
        print(">> Dimuat ke tabel dim_artikel_topik")


if __name__ == "__main__":
    main()
