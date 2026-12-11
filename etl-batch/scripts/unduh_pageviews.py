"""
EXTRACT + CEK INPUT - Unduh file pageviews per jam yang belum diproses.

Kenapa tidak cukup "unduh file jam ini"?
- File per jam baru terbit sekitar 3 jam kemudian (kadang sampai 11 jam).
- Laptop bisa mati atau Docker dimatikan, sehingga ada jam yang terlewat.

Jadi setiap run, script ini:
1. Melihat tabel etl_log: jam mana saja (dalam 48 jam terakhir) yang sudah diproses.
2. Mencari jam yang BELUM diproses dan filenya SUDAH terbit (dicek terbaru dulu).
3. Mengunduh maksimal 3 file per run (bisa diatur), lalu mengecek isinya
   (check input): file gzip bisa dibuka dan formatnya benar.
File yang lolos disimpan di data/raw/ dan menunggu diproses Spark.

Cara pakai manual (di dalam container):
    python /opt/airflow/scripts/unduh_pageviews.py
"""

import gzip
import os
import sys
from datetime import datetime, timedelta, timezone

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wiki_common as wc  # noqa: E402


def jam_sudah_diproses(jam_mulai):
    """Ambil set jam (UTC) yang sudah tercatat di etl_log sejak jam_mulai."""
    conn = wc.koneksi_pg()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT jam_utc FROM etl_log WHERE jam_utc >= %s",
                (jam_mulai.replace(tzinfo=None),),
            )
            return {r[0].replace(tzinfo=timezone.utc) for r in cur.fetchall()}
    finally:
        conn.close()


def file_dalam_antrian():
    os.makedirs(wc.FOLDER_RAW, exist_ok=True)
    return sorted(f for f in os.listdir(wc.FOLDER_RAW) if f.endswith(".gz"))


def cek_input(path):
    """
    CHECK INPUT: pastikan file layak diproses sebelum Spark bekerja.
    - gzip bisa dibuka (file tidak terpotong di awal)
    - 20 baris pertama punya minimal 3 kolom dan kolom ke-3 berupa angka
    Kembalikan (True, pesan) atau (False, alasan).
    """
    dibaca = 0
    try:
        with gzip.open(path, "rt", encoding="utf-8", errors="replace") as f:
            for baris in f:
                dibaca += 1
                bagian = baris.rstrip("\n").split(" ")
                if len(bagian) < 3 or not bagian[2].isdigit():
                    return False, f"baris {dibaca} formatnya tidak sesuai: {baris[:80]!r}"
                if dibaca >= 20:
                    break
    except (OSError, EOFError) as e:
        return False, f"gzip rusak: {e}"
    if dibaca == 0:
        return False, "file kosong"
    return True, "VALID"


def unduh(sesi, jam):
    url = wc.url_file_jam(jam)
    tujuan = os.path.join(wc.FOLDER_RAW, wc.nama_file_jam(jam))
    sementara = tujuan + ".part"
    with sesi.get(url, stream=True, timeout=300) as resp:
        resp.raise_for_status()
        with open(sementara, "wb") as f:
            for potongan in resp.iter_content(chunk_size=1024 * 1024):
                f.write(potongan)
    valid, pesan = cek_input(sementara)
    if not valid:
        os.remove(sementara)
        print(f"   [INVALID] {os.path.basename(tujuan)}: {pesan}")
        return None
    os.replace(sementara, tujuan)
    print(f"   [VALID] {os.path.basename(tujuan)} "
          f"({os.path.getsize(tujuan) / 1e6:.1f} MB)")
    return tujuan


def siapkan_antrian(pakai_db=True):
    """
    Pastikan ada file yang siap diproses di data/raw/.
    Kembalikan daftar nama file yang menunggu diproses.
    """
    antrian = file_dalam_antrian()
    sisa_kuota = wc.MAKS_JAM_PER_RUN - len(antrian)
    if antrian:
        print(f">> Masih ada {len(antrian)} file menunggu dari run sebelumnya: {antrian}")
    if sisa_kuota <= 0:
        return antrian

    sekarang = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    jam_awal = sekarang - timedelta(hours=wc.JAM_LOOKBACK)
    sudah = jam_sudah_diproses(jam_awal) if pakai_db else set()
    sudah_antri = set(antrian)

    # Kandidat: dari 1 jam lalu mundur sampai batas lookback (terbaru dulu,
    # supaya dashboard cepat menampilkan kondisi terkini)
    kandidat = [
        sekarang - timedelta(hours=h) for h in range(1, wc.JAM_LOOKBACK + 1)
    ]
    kandidat = [j for j in kandidat
                if j not in sudah and wc.nama_file_jam(j) not in sudah_antri]
    print(f">> {len(kandidat)} jam dalam {wc.JAM_LOOKBACK} jam terakhir belum diproses.")

    sesi = requests.Session()
    sesi.headers["User-Agent"] = wc.USER_AGENT
    for jam in kandidat:
        if sisa_kuota <= 0:
            break
        resp = sesi.head(wc.url_file_jam(jam), timeout=30, allow_redirects=True)
        if resp.status_code != 200:
            continue  # belum terbit, coba lagi di run berikutnya
        print(f">> Mengunduh jam {jam:%Y-%m-%d %H}:00 UTC")
        if unduh(sesi, jam):
            sisa_kuota -= 1

    antrian = file_dalam_antrian()
    print(f">> File siap diproses: {len(antrian)}")
    return antrian


def untuk_airflow():
    """Dipanggil ShortCircuitOperator: True = ada file, lanjutkan pipeline."""
    return len(siapkan_antrian()) > 0


if __name__ == "__main__":
    pakai_db = "--tanpa-db" not in sys.argv
    hasil = siapkan_antrian(pakai_db=pakai_db)
    sys.exit(0 if hasil else 1)
