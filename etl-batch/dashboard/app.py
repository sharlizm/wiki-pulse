"""
Dashboard Wiki Pulse Indonesia (Streamlit).

Dashboard hanya MEMBACA tabel di PostgreSQL yang diisi pipeline Airflow:
  Pantauan per jam : mart_topik_hourly, mart_lonjakan_hourly, fact_artikel_hourly, etl_log
  Perkiraan        : fact_topik_daily, mart_forecast_daily, mart_evaluasi_model,
                     mart_feature_importance

Sistem desain (dipakai semua komponen):
  Warna   : latar #EFF0F0, permukaan #FFFFFF, garis #DADDE2, teks #000741,
            navy #062A78, biru #095BAF, mustard #EEDD55, amber #E9AD17
  Huruf   : Bricolage Grotesque (judul dan angka besar), Inter (teks, label, tabel)
            Keduanya disimpan di static/fonts, jadi tetap tampil walau offline.
  Jarak   : kelipatan 4 px (4, 8, 12, 16, 24, 32)
  Sudut   : 12 px untuk kartu, 8 px untuk tombol, 6 px untuk badge
"""

import html
import json
import os
import re
from pathlib import Path
from datetime import timedelta
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlparse
from urllib.request import Request, urlopen

import pandas as pd
import plotly.graph_objects as go
import psycopg2
import streamlit as st



# ==============================================================================
# FUNGSI ANALITIK LOKAL
# Disimpan langsung di app.py agar dashboard tidak membutuhkan modul tambahan.
# ==============================================================================
def empirical_forecast_band(
    backtest: pd.DataFrame,
    future: pd.DataFrame,
    *,
    lower_quantile: float = 0.10,
    upper_quantile: float = 0.90,
    min_observations: int = 8,
) -> tuple[pd.DataFrame, dict | None]:
    """Bentuk rentang forecast empiris dari rasio aktual/prediksi backtest.

    Rentang ini merupakan envelope empiris, bukan prediction interval
    probabilistik formal. Jika observasi valid tidak mencukupi, forecast
    dikembalikan tanpa batas bawah/atas agar tidak memberi kepastian semu.
    """
    import math

    if not 0 <= lower_quantile < upper_quantile <= 1:
        raise ValueError("Kuantil harus memenuhi 0 <= lower < upper <= 1.")
    if min_observations < 1:
        raise ValueError("min_observations minimal 1.")

    kolom_backtest = {"aktual", "prediksi"}
    kolom_future = {"prediksi"}
    hilang_backtest = kolom_backtest.difference(backtest.columns)
    hilang_future = kolom_future.difference(future.columns)
    if hilang_backtest:
        raise ValueError(
            "Kolom backtest tidak lengkap: " + ", ".join(sorted(hilang_backtest)) + "."
        )
    if hilang_future:
        raise ValueError(
            "Kolom forecast tidak lengkap: " + ", ".join(sorted(hilang_future)) + "."
        )

    aktual = pd.to_numeric(backtest["aktual"], errors="coerce")
    prediksi = pd.to_numeric(backtest["prediksi"], errors="coerce")
    valid = (
        aktual.notna()
        & prediksi.notna()
        & aktual.gt(0)
        & prediksi.gt(0)
        & aktual.map(lambda nilai: math.isfinite(float(nilai)))
        & prediksi.map(lambda nilai: math.isfinite(float(nilai)))
    )
    rasio = (aktual.loc[valid] / prediksi.loc[valid]).replace(
        [float("inf"), float("-inf")], float("nan")
    ).dropna()

    if len(rasio) < min_observations:
        return future.copy(), None

    faktor_bawah = float(rasio.quantile(lower_quantile))
    faktor_atas = float(rasio.quantile(upper_quantile))
    if not math.isfinite(faktor_bawah) or not math.isfinite(faktor_atas):
        return future.copy(), None

    faktor_bawah, faktor_atas = sorted(
        (max(0.0, faktor_bawah), max(0.0, faktor_atas))
    )
    hasil = future.copy()
    nilai_depan = pd.to_numeric(hasil["prediksi"], errors="coerce").clip(lower=0)
    hasil["batas_bawah"] = nilai_depan * faktor_bawah
    hasil["batas_atas"] = nilai_depan * faktor_atas

    diagnostik = {
        "jumlah_observasi": int(len(rasio)),
        "kuantil_bawah": float(lower_quantile),
        "kuantil_atas": float(upper_quantile),
        "faktor_bawah": faktor_bawah,
        "faktor_atas": faktor_atas,
    }
    return hasil, diagnostik


def summarize_article_history(detail: pd.DataFrame) -> dict:
    """Hitung ringkasan pageviews dan proporsi perangkat dari histori artikel."""
    kolom_wajib = {"jam_wib", "views", "views_desktop", "views_mobile"}
    hilang = kolom_wajib.difference(detail.columns)
    if hilang:
        raise ValueError("Kolom histori artikel tidak lengkap: " + ", ".join(sorted(hilang)) + ".")
    if detail.empty:
        raise ValueError("Histori artikel kosong.")

    views = pd.to_numeric(detail["views"], errors="coerce").fillna(0)
    desktop = pd.to_numeric(detail["views_desktop"], errors="coerce").fillna(0)
    mobile = pd.to_numeric(detail["views_mobile"], errors="coerce").fillna(0)
    # Gunakan posisi baris agar tetap aman saat DataFrame memiliki indeks duplikat.
    posisi_puncak = int(views.to_numpy().argmax())
    total_perangkat = float(desktop.sum() + mobile.sum())

    return {
        "total_pageviews": float(views.sum()),
        "rata_pageviews_per_jam": float(views.mean()),
        "pageviews_puncak": float(views.iloc[posisi_puncak]),
        "jam_puncak": pd.Timestamp(detail["jam_wib"].iloc[posisi_puncak]),
        "porsi_mobile": float(mobile.sum() / total_perangkat * 100) if total_perangkat else None,
        "jumlah_catatan": int(len(detail)),
    }


def hourly_data_gaps(
    end_time,
    recorded_times,
    *,
    window_hours: int = 48,
) -> tuple[pd.DatetimeIndex, pd.DatetimeIndex]:
    """Kembalikan jam yang diharapkan dan jam yang belum memiliki catatan ETL."""
    if window_hours < 1:
        raise ValueError("window_hours minimal 1.")

    akhir = pd.Timestamp(end_time)
    ekspektasi = pd.date_range(end=akhir, periods=window_hours, freq="h")
    waktu_tercatat = pd.to_datetime(recorded_times, errors="coerce")
    tercatat = pd.DatetimeIndex(waktu_tercatat).dropna().unique()
    return ekspektasi, ekspektasi.difference(tercatat)


# ==============================================================================
# PENGATURAN DATA
# ==============================================================================
PG = dict(
    host=os.environ.get("WIKI_PG_HOST", "target-postgres"),
    port=int(os.environ.get("WIKI_PG_PORT", "5432")),
    dbname=os.environ.get("WIKI_PG_DB", "wiki_warehouse"),
    user=os.environ.get("WIKI_PG_USER", "de_user"),
    password=os.environ.get("WIKI_PG_PASSWORD", "password123"),
)

# ---- warna (satu sumber untuk CSS dan grafik) --------------------------------
LATAR, PERMUKAAN, GARIS, GARIS_HALUS = "#EFF0F0", "#FFFFFF", "#DADDE2", "#E9EBEE"
TINTA, REDUP, SAMAR = "#000741", "#4B5372", "#7C829B"
NAVY, BIRU, BIRU_MUDA, BIRU_50 = "#062A78", "#095BAF", "#8DB0DA", "#E3ECF7"
MUSTARD, AMBER, AMBER_50 = "#EEDD55", "#E9AD17", "#FBF3D3"

# kode topik -> (nama, warna di grafik). Warna diturunkan dari palet yang sama.
TOPIK = {
    "bencana": ("Bencana", AMBER),
    "kesehatan": ("Kesehatan", BIRU),
    "politik": ("Politik", NAVY),
    "hukum_kriminal": ("Hukum & Kriminal", "#A87C0C"),
    "ekonomi": ("Ekonomi", "#5C6B8A"),
    "olahraga": ("Olahraga", BIRU_MUDA),
    "transportasi_liburan": ("Transportasi & Liburan", "#7D8AA8"),
    "hiburan": ("Hiburan", "#C7A51E"),
}
NAMA_KHUSUS = {"semua": "Seluruh Wikipedia Indonesia", "lainnya": "Lainnya",
               "SEMUA_TOPIK": "Gabungan semua topik"}

# status lonjakan -> (kata, kelas CSS badge)
SUASANA = {
    "melonjak": ("Heboh", "heboh"),
    "naik": ("Ramai", "ramai"),
    "normal": ("Tenang", "tenang"),
    "turun": ("Sepi", "sepi"),
    "belum_cukup_data": ("Mengamati", "amati"),
}
NAMA_MODEL = {"seasonal_naive": "Seasonal naive", "linear_regression": "Linear Regression",
              "gbt": "Gradient Boosted Trees"}
NAMA_FITUR = {
    "lag7_rel": "Pola minggu lalu", "lag14_rel": "Pola 2 minggu lalu",
    "lag21_rel": "Pola 3 minggu lalu", "lag28_rel": "Pola 4 minggu lalu",
    "rata7_rel": "Rata-rata 7 hari", "hari": "Hari dalam seminggu", "bulan": "Bulan",
    "akhir_pekan": "Akhir pekan", "libur": "Libur nasional", "lebaran": "Sekitar Lebaran",
    "ramadan": "Bulan Ramadan",
}
BULAN = ["Januari", "Februari", "Maret", "April", "Mei", "Juni", "Juli", "Agustus",
         "September", "Oktober", "November", "Desember"]
HARI = ["Senin", "Selasa", "Rabu", "Kamis", "Jumat", "Sabtu", "Minggu"]

# Judul yang tidak ditampilkan di daftar artikel (konten dewasa dan judi).
# Datanya tetap ada di database dan tetap ikut dihitung di total per jam/per topik;
# yang disembunyikan hanya nama artikelnya di tabel, grafik, overview, dan insight.
POLA_DISEMBUNYIKAN = re.compile(
    r"porn|xnxx|xvideos|xhamster|redtube|youporn|onlyfans|brazzers|chaturbate|spankbang"
    r"|\b(sex|seks|bokep|bugil|telanjang|erotis|erotika|hentai|xxx|mesum|jav|ngentot|cabul)\b"
    r"|\b(togel|judi|perjudian|kasino|casino|lotre|lotere|pools|sbobet|slot online)\b"
    r"|^toto( ltd\.?| macau)?$",
    re.IGNORECASE,
)

# Gunakan path absolut agar favicon tetap ditemukan meskipun Streamlit
# dijalankan dari working directory yang berbeda.
APP_DIR = Path(__file__).resolve().parent
FAVICON_PATH = APP_DIR / "static" / "favicon.png"          # Si Pulsi
if not FAVICON_PATH.is_file():
    FAVICON_PATH = APP_DIR / "static" / "favicon.svg"

st.set_page_config(
    page_title="Wiki Pulse Indonesia",
    page_icon=str(FAVICON_PATH) if FAVICON_PATH.is_file() else "📊",
    layout="wide",
    initial_sidebar_state="auto",
)

# ==============================================================================
# GAYA (design tokens + komponen)
# ==============================================================================
st.markdown(f"""
<style>
@font-face {{font-family:'Bricolage Grotesque'; src:url('app/static/fonts/bricolage-grotesque.woff2') format('woff2');
  font-weight:200 800; font-stretch:75% 100%; font-display:swap;}}
@font-face {{font-family:'Inter'; src:url('app/static/fonts/inter.woff2') format('woff2');
  font-weight:100 900; font-display:swap;}}
:root {{
  --latar:{LATAR}; --permukaan:{PERMUKAAN}; --garis:{GARIS}; --garis-halus:{GARIS_HALUS};
  --tinta:{TINTA}; --redup:{REDUP}; --samar:{SAMAR};
  --navy:{NAVY}; --biru:{BIRU}; --biru-50:{BIRU_50}; --mustard:{MUSTARD}; --amber:{AMBER}; --amber-50:{AMBER_50};
  --f-judul:'Bricolage Grotesque', 'Inter', sans-serif; --f-teks:'Inter', sans-serif;
  --r-kartu:12px; --r-kontrol:8px; --r-badge:6px;
}}
html, body, .stApp, .stMarkdown, button, input, textarea, [data-testid="stWidgetLabel"] {{
  font-family:var(--f-teks); color:var(--tinta); font-feature-settings:'tnum' 1, 'cv11' 1;
}}
.stApp {{background:var(--latar);}}

/* ---- hilangkan elemen bawaan yang tidak perlu ---- */
[data-testid="stToolbar"], [data-testid="stDecoration"], [data-testid="stAppDeployButton"], #MainMenu, footer {{display:none !important;}}
[data-testid="stHeader"] {{background:transparent; height:0;}}
.block-container {{padding:32px 32px 48px 32px; max-width:1360px;}}
[data-testid="stHorizontalBlock"] {{gap:16px;}}
[data-testid="stVerticalBlock"] {{gap:16px;}}
[data-testid="stMarkdownContainer"] {{margin-bottom:0 !important;}}

/* ---- sidebar navy ---- */
[data-testid="stSidebar"] {{background:var(--navy); min-width:256px !important; max-width:256px !important;}}
[data-testid="stSidebar"] > div:first-child {{padding-top:8px;}}
[data-testid="stSidebar"] [data-testid="stVerticalBlock"] {{gap:8px;}}
[data-testid="stSidebar"] * {{color:#E6EAF3;}}
[data-testid="stSidebarCollapseButton"] svg, [data-testid="stSidebarCollapsedControl"] svg {{fill:currentColor;}}
.sb-merek {{display:flex; align-items:center; gap:10px; padding:4px 4px 20px 4px;}}
.sb-merek .nama {{font-family:var(--f-judul); font-weight:700; font-size:19px; letter-spacing:-0.02em; color:#FFFFFF;}}
.sb-merek .ket {{font-size:12px; color:#A9B7D6 !important; line-height:1.35;}}
 .sb-judul {{font-size:12px; font-weight:600; color:#8FA0C7 !important; padding:4px 4px 0 4px;}}
/* Tautan navigasi halaman Streamlit ditata seperti menu sidebar Wiki Pulse. */
[data-testid="stSidebar"] [data-testid="stPageLink"] {{
  width:100%; margin:0 !important; padding:0 !important;
}}
[data-testid="stSidebar"] [data-testid="stPageLink"] a {{
  display:flex; align-items:center; width:100%; min-height:40px; box-sizing:border-box;
  padding:9px 12px !important; margin:0 !important; border-radius:var(--r-kontrol);
  border-left:3px solid transparent; background:transparent;
  color:#C9D3EA !important; text-decoration:none !important;
  font-size:14px; font-weight:500; transition:background .15s ease, color .15s ease;
}}
[data-testid="stSidebar"] [data-testid="stPageLink"] a:hover {{
  background:rgba(239,240,240,.07); color:#FFFFFF !important;
}}
[data-testid="stSidebar"] [data-testid="stPageLink"] a[aria-current="page"] {{
  background:rgba(239,240,240,.12); border-left-color:var(--mustard);
  color:#FFFFFF !important; font-weight:600;
}}
[data-testid="stSidebar"] [data-testid="stPageLink"] a p,
[data-testid="stSidebar"] [data-testid="stPageLink"] a span {{
  color:inherit !important; font-size:14px; font-weight:inherit;
}}
[data-testid="stSidebar"] [data-testid="stPageLink"] a:focus-visible {{
  outline:2px solid var(--mustard); outline-offset:2px;
}}
[data-testid="stSidebar"] [role="radiogroup"] {{gap:2px;}}
[data-testid="stSidebar"] [role="radiogroup"] label {{width:100%; padding:9px 12px; border-radius:var(--r-kontrol); margin:0;}}
[data-testid="stSidebar"] [role="radiogroup"] label > div:first-child {{display:none;}}
[data-testid="stSidebar"] [role="radiogroup"] label p {{font-size:14px; font-weight:500; color:#C9D3EA;}}
[data-testid="stSidebar"] [role="radiogroup"] label:hover {{background:rgba(239,240,240,.07);}}
[data-testid="stSidebar"] [role="radiogroup"] label:has(input:checked) {{background:rgba(239,240,240,.12); box-shadow:inset 3px 0 0 var(--mustard);}}
[data-testid="stSidebar"] [role="radiogroup"] label:has(input:checked) p {{color:#FFFFFF; font-weight:600;}}
.sb-status {{margin:16px 0 4px 0; padding:14px; border:1px solid rgba(239,240,240,.16); border-radius:var(--r-kartu);}}
.sb-status .baris {{display:flex; align-items:center; gap:8px; font-size:13px; font-weight:600; color:#FFFFFF !important;}}
.sb-status .nilai {{font-family:var(--f-judul); font-size:24px; font-weight:650; color:#FFFFFF !important; margin-top:8px; letter-spacing:-0.02em;}}
.sb-status .ket {{font-size:12px; color:#A9B7D6 !important; line-height:1.5;}}
[data-testid="stSidebar"] button {{background:transparent; border:1px solid rgba(239,240,240,.28); border-radius:var(--r-kontrol);}}
[data-testid="stSidebar"] button:hover {{border-color:var(--mustard); background:rgba(238,221,85,.08);}}
[data-testid="stSidebar"] button p {{font-size:13px; font-weight:600;}}
.sb-kaki {{font-size:12px; line-height:1.6; color:#8FA0C7 !important; padding:24px 4px 0 4px;}}
.titik-hidup {{width:8px; height:8px; border-radius:50%; background:var(--mustard); position:relative; flex:none; display:inline-block;}}
@media (prefers-reduced-motion: no-preference) {{
  .titik-hidup::after {{content:""; position:absolute; inset:-4px; border-radius:50%; border:2px solid var(--mustard);
    animation:denyut 2s ease-out infinite;}}
  @keyframes denyut {{from {{transform:scale(.5); opacity:.9}} to {{transform:scale(1.7); opacity:0}}}}
}}

/* ---- kepala halaman ---- */
.kepala {{display:flex; justify-content:space-between; align-items:flex-end; gap:16px; flex-wrap:wrap; margin-bottom:4px;}}
.kepala h1 {{font-family:var(--f-judul); font-size:32px; font-weight:700; letter-spacing:-0.03em; line-height:1.1;
  color:var(--tinta); margin:0; padding:0;}}
.kepala .sub {{font-size:14px; color:var(--redup); margin-top:6px;}}

/* ---- kartu (HTML dan kontainer Streamlit memakai aturan yang sama) ---- */
.kartu, [data-testid="stVerticalBlockBorderWrapper"]:has(> div > [class*="st-key-kartu"]) {{
  background:var(--permukaan); border:1px solid var(--garis) !important; border-radius:var(--r-kartu) !important;
  display:block; width:100% !important; max-width:100% !important; min-width:0 !important;
  padding:20px; margin:0; box-shadow:none; box-sizing:border-box;
  height:auto !important; min-height:0 !important;
  /* Kartu harus meregang selebar kolom induk, bukan mengikuti lebar intrinsic teks. */
  align-self:stretch !important; flex:0 1 auto;
  container-type:inline-size; container-name:kartu;
}}
/* Kolom tetap memakai proporsi st.columns(), sedangkan kartu mengisi lebar kolomnya. */
[data-testid="stHorizontalBlock"] {{width:100%; min-width:0; align-items:stretch !important;}}
[data-testid="stColumn"] {{min-width:0 !important; max-width:100%;}}
[data-testid="stColumn"] [data-testid="stVerticalBlockBorderWrapper"]:has([class*="st-key-kartu"]) {{
  display:block; width:100% !important; max-width:100% !important; min-width:0 !important;
  height:auto !important; min-height:0 !important; align-self:stretch !important; flex:0 1 auto;
}}
.kartu-judul {{display:flex; justify-content:space-between; align-items:baseline; gap:12px;}}
.kartu-judul h3 {{font-family:var(--f-teks); font-size:15px; font-weight:650; letter-spacing:-0.005em; color:var(--tinta);
  margin:0; padding:0; line-height:1.3;}}
.kartu-judul .kanan {{font-size:12px; color:var(--samar); white-space:nowrap;}}
.kartu-ket {{font-size:13px; color:var(--redup); line-height:1.5; margin-top:4px;}}
.kartu-catatan {{font-size:12px; color:var(--samar); line-height:1.5; margin-top:12px;}}

/* ---- kartu metrik ---- */
.grid-metrik {{
  display:grid; grid-template-columns:repeat(4, minmax(0,1fr)); gap:16px;
  width:100%; min-width:0; max-width:100%; box-sizing:border-box;
}}
/* Breakpoint mengikuti lebar kartu induk, bukan lebar viewport. */
@container kartu (max-width: 760px) {{
  .grid-metrik {{grid-template-columns:repeat(2, minmax(0,1fr)); gap:12px;}}
  .grid-metrik .metrik {{padding:16px;}}
  .grid-metrik .metrik .angka {{font-size:clamp(23px, 5cqi, 32px);}}
}}
@container kartu (max-width: 390px) {{
  .grid-metrik {{grid-template-columns:1fr;}}
}}
@media (max-width: 560px) {{
  .grid-metrik {{grid-template-columns:repeat(2,minmax(0,1fr)); gap:12px;}}
  .metrik .bawah {{flex-wrap:wrap;}}
  .block-container {{padding:56px 16px 40px 16px;}} .kepala h1 {{font-size:28px;}}
}}
.metrik {{min-width:0; max-width:100%; width:100%; box-sizing:border-box; overflow:hidden;}}
.metrik .label {{font-size:13px; font-weight:500; color:var(--redup); line-height:1.45; overflow-wrap:anywhere;}}
.metrik .angka {{
  display:flex; align-items:baseline; flex-wrap:wrap; gap:4px;
  min-width:0; max-width:100%; overflow:hidden;
  font-family:var(--f-judul); font-size:clamp(23px, 2.4vw, 36px); font-weight:650;
  letter-spacing:-0.035em; line-height:1.08; color:var(--tinta); margin-top:12px;
  font-variation-settings:'opsz' 96; overflow-wrap:anywhere; word-break:break-word;
}}
.metrik .angka .nilai {{display:inline-block; min-width:0; max-width:100%; overflow-wrap:anywhere; word-break:break-word;}}
.metrik .angka small {{font-family:var(--f-teks); font-size:14px; font-weight:500; letter-spacing:0; color:var(--redup); margin-left:0; white-space:normal;}}
.metrik .bawah {{display:flex; flex-wrap:wrap; align-items:center; gap:8px; min-width:0; margin-top:12px; font-size:12px; color:var(--samar); overflow-wrap:anywhere;}}
.delta {{display:inline-flex; align-items:center; font-size:12px; font-weight:600; padding:2px 6px; border-radius:var(--r-badge);}}
.delta.naik {{background:var(--amber-50); color:#7A5800;}}
.delta.turun {{background:var(--biru-50); color:var(--navy);}}
.delta.datar {{background:var(--latar); color:var(--redup);}}

/* ---- badge status ---- */
.badge {{display:inline-flex; align-items:center; gap:6px; font-size:12px; font-weight:600; padding:3px 8px;
  border-radius:var(--r-badge); white-space:nowrap; line-height:1.4;}}
.badge::before {{content:""; width:6px; height:6px; border-radius:50%; background:currentColor;}}
.badge.heboh {{background:var(--amber); color:var(--tinta);}}
.badge.heboh::before {{background:var(--tinta);}}
.badge.ramai {{background:var(--amber-50); color:#7A5800; box-shadow:inset 0 0 0 1px var(--mustard);}}
.badge.tenang {{background:var(--latar); color:var(--redup);}}
.badge.sepi {{background:var(--biru-50); color:var(--navy);}}
.badge.amati {{background:transparent; color:var(--samar); box-shadow:inset 0 0 0 1px var(--garis);}}

/* ---- kartu sorotan (satu-satunya kartu berwarna) ---- */
.sorotan {{background:var(--mustard); border:1px solid var(--mustard); border-radius:var(--r-kartu); padding:24px;
  height:100%; display:flex; flex-direction:column;}}
.sorotan .label {{display:flex; align-items:center; gap:8px; font-size:13px; font-weight:600; color:var(--tinta);}}
.sorotan .label .titik-hidup {{background:var(--tinta);}}
.sorotan .label .titik-hidup::after {{border-color:var(--tinta);}}
.sorotan .judul {{font-family:var(--f-judul); font-size:clamp(30px, 3.2vw, 44px); font-weight:700; letter-spacing:-0.035em;
  line-height:1.02; margin:16px 0 0 0; color:var(--tinta); font-variation-settings:'opsz' 96;}}
.sorotan .judul a {{color:inherit; text-decoration:none;}}
.sorotan .judul a:hover, .sorotan .judul a:focus-visible {{text-decoration:underline; text-decoration-thickness:2px;}}
.sorotan .fakta {{display:flex; flex-wrap:wrap; gap:16px 28px; margin-top:20px;}}
.sorotan .fakta div span {{display:block; font-size:12px; color:#3A3F5C;}}
.sorotan .fakta div b {{display:block; font-family:var(--f-judul); font-size:22px; font-weight:650; letter-spacing:-0.02em; margin-top:2px;}}
.sorotan svg {{display:block; width:100%; height:56px; margin-top:auto; padding-top:20px;}}
.sorotan .menyusul {{border-top:1px solid rgba(0,7,65,.18); margin-top:16px; padding-top:12px; font-size:13px; line-height:1.9;}}
.sorotan .menyusul span {{color:#3A3F5C;}}
.sorotan .menyusul a {{color:var(--tinta); font-weight:600; text-decoration:none; margin-right:14px; display:inline-block;}}
.sorotan .menyusul a:hover, .sorotan .menyusul a:focus-visible {{text-decoration:underline;}}

/* ---- overview Wikipedia di dalam kartu artikel terpopuler ---- */
.wp-overview-panel {{height:100%; min-width:0; display:flex; flex-direction:column; gap:14px;}}
.wp-overview-main {{display:grid; grid-template-columns:minmax(180px, 0.9fr) minmax(0, 1.1fr); gap:18px; align-items:start;}}
.wp-overview-image {{width:100%; height:210px; object-fit:cover; border-radius:10px; border:1px solid var(--garis-halus); background:var(--latar);}}
.wp-overview-title {{font-family:var(--f-judul); font-size:clamp(22px, 2.1vw, 30px); line-height:1.08; font-weight:700; letter-spacing:-.025em; margin:0 0 9px 0; color:var(--tinta); overflow-wrap:anywhere;}}
.wp-overview-title a {{color:inherit; text-decoration:none;}}
.wp-overview-title a:hover {{text-decoration:underline;}}
.wp-overview-category {{display:inline-flex; max-width:100%; flex-wrap:wrap; gap:6px; margin:0 0 10px 0;}}
.wp-overview-category span {{display:inline-block; border-radius:7px; padding:5px 9px; background:var(--biru-50); color:var(--navy); font-size:12px; font-weight:600; line-height:1.35;}}
.wp-overview-description {{font-size:13px; color:var(--redup); line-height:1.5; margin:0 0 8px 0;}}
.wp-overview-extract {{font-size:14px; color:var(--tinta); line-height:1.6; margin:0;}}
.wp-overview-meta {{display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:10px; border-top:1px solid var(--garis-halus); padding-top:13px; margin-top:auto;}}
.wp-overview-meta-item {{min-width:0; padding:4px 8px; border-right:1px solid var(--garis-halus);}}
.wp-overview-meta-item:last-child {{border-right:0;}}
.wp-overview-meta-item .label {{font-size:11px; color:var(--samar); line-height:1.35;}}
.wp-overview-meta-item .value {{font-family:var(--f-judul); font-size:16px; font-weight:650; color:var(--tinta); margin-top:4px; line-height:1.25; overflow-wrap:anywhere;}}
.wp-overview-link {{display:inline-flex; margin-top:10px; font-size:12px; font-weight:650; color:var(--biru); text-decoration:none;}}
.wp-overview-link:hover {{text-decoration:underline;}}
.st-key-kartu-overview-featured-article [data-testid="stImage"] img {{
  width:100%; max-height:230px; object-fit:cover; border-radius:10px; border:1px solid var(--garis-halus);
}}
@media (max-width: 900px) {{
  .wp-overview-main {{grid-template-columns:minmax(0,1fr);}}
  .wp-overview-image {{height:220px;}}
}}
@media (max-width: 560px) {{
  .wp-overview-meta {{grid-template-columns:1fr;}}
  .wp-overview-meta-item {{border-right:0; border-bottom:1px solid var(--garis-halus); padding:8px 0;}}
  .wp-overview-meta-item:last-child {{border-bottom:0;}}
}}

/* ---- kartu artikel teratas: kartu kuning | overview Wikipedia, tinggi sama ---- */
.fitur-grid {{display:grid; grid-template-columns:minmax(0,5fr) minmax(0,7fr); gap:24px; align-items:stretch; margin-top:16px;}}
.fitur-grid .sorotan {{height:auto;}}
.wpo {{display:flex; flex-direction:column; min-width:0;}}
.wpo-atas {{display:grid; grid-template-columns:minmax(0,5fr) minmax(0,7fr); gap:20px; align-items:start;}}
.wpo-atas.tanpa-gambar {{grid-template-columns:minmax(0,1fr);}}
.wpo-gambar {{display:block; border-radius:10px; overflow:hidden; border:1px solid var(--garis-halus); background:var(--latar);}}
.wpo-gambar img {{display:block; width:100%; aspect-ratio:4/5; object-fit:cover;}}
.wpo-teks {{display:flex; flex-direction:column; min-width:0;}}
.wpo-judul {{font-family:var(--f-judul); font-size:clamp(24px, 2.2vw, 32px); line-height:1.05; font-weight:700;
  letter-spacing:-.03em; color:var(--tinta); overflow-wrap:anywhere;}}
.wpo-judul a {{color:inherit; text-decoration:none;}}
.wpo-judul a:hover, .wpo-judul a:focus-visible {{text-decoration:underline;}}
.wpo-deskripsi {{font-size:13px; color:var(--redup); line-height:1.5; margin-top:6px;}}
.wpo-kategori {{display:flex; flex-wrap:wrap; gap:6px; margin-top:12px;}}
.wpo-kategori span {{border-radius:var(--r-badge); padding:3px 8px; background:var(--biru-50); color:var(--navy);
  font-size:12px; font-weight:600; line-height:1.4;}}
.wpo-ringkas {{font-size:14px; line-height:1.6; color:var(--tinta); margin:14px 0 0 0;
  display:-webkit-box; -webkit-line-clamp:7; -webkit-box-orient:vertical; overflow:hidden;}}
.wpo-ringkas.redup {{color:var(--redup);}}
.wpo-link {{margin-top:10px; font-size:13px; font-weight:600; color:var(--biru) !important; text-decoration:none;}}
.wpo-link:hover, .wpo-link:focus-visible {{text-decoration:underline;}}
.wpo-meta {{display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); margin-top:auto; padding-top:16px;
  border-top:1px solid var(--garis-halus);}}
.wpo-atas + .wpo-meta {{margin-top:auto;}}
.wpo > .wpo-atas {{margin-bottom:20px;}}
.wpo-meta-item {{min-width:0; padding:0 12px; border-left:1px solid var(--garis-halus);}}
.wpo-meta-item:first-child {{padding-left:0; border-left:0;}}
.wpo-meta-item .label {{font-size:12px; color:var(--samar); line-height:1.4;}}
.wpo-meta-item .value {{font-family:var(--f-judul); font-size:17px; font-weight:650; color:var(--tinta);
  margin-top:4px; line-height:1.25; letter-spacing:-.01em;}}
@media (max-width: 1100px) {{ .fitur-grid {{grid-template-columns:minmax(0,1fr);}} }}
@media (max-width: 640px) {{
  .wpo-atas {{grid-template-columns:minmax(0,1fr);}}
  .wpo-gambar img {{aspect-ratio:16/9;}}
  .wpo-meta {{grid-template-columns:minmax(0,1fr); gap:10px;}}
  .wpo-meta-item {{padding:0; border-left:0;}}
}}

/* ---- kartu berdampingan dibuat sama tinggi (kalau kartu itu satu-satunya isi kolomnya) ---- */
[data-testid="stColumn"]:has(> [data-testid="stVerticalBlockBorderWrapper"] > div > [data-testid="stVerticalBlock"] > [data-testid="stVerticalBlockBorderWrapper"]:only-child > div > [class*="st-key-kartu"]) > [data-testid="stVerticalBlockBorderWrapper"],
[data-testid="stColumn"]:has(> [data-testid="stVerticalBlockBorderWrapper"] > div > [data-testid="stVerticalBlock"] > [data-testid="stVerticalBlockBorderWrapper"]:only-child > div > [class*="st-key-kartu"]) > [data-testid="stVerticalBlockBorderWrapper"] > div,
[data-testid="stColumn"]:has(> [data-testid="stVerticalBlockBorderWrapper"] > div > [data-testid="stVerticalBlock"] > [data-testid="stVerticalBlockBorderWrapper"]:only-child > div > [class*="st-key-kartu"]) > [data-testid="stVerticalBlockBorderWrapper"] > div > [data-testid="stVerticalBlock"],
[data-testid="stColumn"] > [data-testid="stVerticalBlockBorderWrapper"] > div > [data-testid="stVerticalBlock"] > [data-testid="stVerticalBlockBorderWrapper"]:only-child:has(> div > [class*="st-key-kartu"]) {{
  height:100% !important;
}}

/* ---- insight otomatis ---- */
ol.insight {{list-style:none; margin:16px 0 0 0; padding:0; display:flex; flex-direction:column; gap:12px;}}
ol.insight li {{display:flex; gap:12px; align-items:flex-start; font-size:15px; line-height:1.55; color:var(--tinta); margin:0;}}
ol.insight li .no {{flex:none; width:24px; height:24px; border-radius:var(--r-badge); background:var(--amber-50);
  color:#7A5800; font-size:12px; font-weight:700; display:inline-flex; align-items:center; justify-content:center; margin-top:1px;}}
.insight-kaki {{margin-top:16px;}}
/* catatan kecil di kartu Insight menempel di dasar kartu */
[data-testid="stVerticalBlockBorderWrapper"]:has(> div > .st-key-kartu-insight-overview) > div,
.st-key-kartu-insight-overview {{height:100%;}}
.st-key-kartu-insight-overview > div:last-child {{margin-top:auto;}}

/* ---- tabel ---- */
.tabel {{width:100%; border-collapse:collapse; font-size:13px; margin-top:12px;}}
.stMarkdown table.tabel, .stMarkdown table.tabel th, .stMarkdown table.tabel td {{border:none; background:transparent;}}
.stMarkdown table.tabel th {{font-size:12px; font-weight:500; color:var(--samar); text-align:left; padding:8px 12px 8px 0;
  border-bottom:1px solid var(--garis); white-space:nowrap;}}
.stMarkdown table.tabel td {{padding:10px 12px 10px 0; border-bottom:1px solid var(--garis-halus); vertical-align:middle; color:var(--tinta);}}
.stMarkdown table.tabel tr:last-child td {{border-bottom:none;}}
.stMarkdown table.tabel .kanan {{text-align:right;}}
.stMarkdown table.tabel .no {{color:var(--samar); width:28px; font-weight:500;}}
.stMarkdown table.tabel .angka {{font-weight:600; text-align:right; white-space:nowrap;}}
.stMarkdown table.tabel .judul a {{color:var(--tinta); font-weight:550; text-decoration:none;}}
.stMarkdown table.tabel .judul a:hover, .stMarkdown table.tabel .judul a:focus-visible {{color:var(--biru); text-decoration:underline;}}
.stMarkdown table.tabel .topik {{display:inline-flex; align-items:center; gap:6px; color:var(--redup); white-space:nowrap;}}
.stMarkdown table.tabel .topik i {{width:8px; height:8px; border-radius:2px; display:inline-block;}}
.stMarkdown table.tabel svg {{display:block; width:120px; height:28px;}}
.stMarkdown table.tabel .redup {{color:var(--redup);}}
.stMarkdown table.tabel .potong {{max-width:260px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis;}}
.stMarkdown table.tabel tr.terbaik td {{font-weight:600;}}
.stMarkdown table.tabel tr.pilih td {{background:var(--latar);}}
.stMarkdown table.tabel td.juara {{color:var(--navy); font-weight:700;}}
.stMarkdown table.tabel td.juara::after {{content:" terbaik"; font-size:11px; font-weight:600; color:#7A5800;
  background:var(--amber-50); border-radius:var(--r-badge); padding:1px 5px; margin-left:6px;}}
.gulir {{overflow-x:auto;}}

/* ---- batang horizontal ---- */
.batang {{display:grid; grid-template-columns:minmax(110px, 160px) 1fr 56px; gap:12px; align-items:center;
  font-size:13px; padding:7px 0;}}
.batang .jalur {{height:8px; background:var(--latar); border-radius:4px;}}
.batang .isi {{height:8px; border-radius:4px; background:var(--navy);}}
.batang .nilai {{text-align:right; font-weight:600;}}
.porsi {{display:flex; height:10px; border-radius:5px; overflow:hidden; gap:2px; margin-top:16px;}}
.legenda {{display:flex; flex-wrap:wrap; gap:6px 16px; margin-top:12px; font-size:12px; color:var(--redup);}}
.legenda span {{display:inline-flex; align-items:center; gap:6px;}}
.legenda i {{width:8px; height:8px; border-radius:2px; display:inline-block;}}

/* ---- kontrol Streamlit (pills, segmented, expander) ---- */
[data-testid="stBaseButton-pills"], [data-testid="stBaseButton-segmented_control"] {{
  background:var(--permukaan); border:1px solid var(--garis); color:var(--redup); border-radius:var(--r-kontrol) !important;
  font-size:13px; font-weight:500; min-height:32px; height:32px; padding:0 12px; line-height:1;
  display:inline-flex; align-items:center;
}}
[data-testid="stBaseButton-pillsActive"], [data-testid="stBaseButton-segmented_controlActive"] {{
  background:var(--navy) !important; border:1px solid var(--navy) !important; color:#FFFFFF !important;
  border-radius:var(--r-kontrol) !important; font-size:13px; font-weight:600; min-height:32px; height:32px;
  padding:0 12px; line-height:1; display:inline-flex; align-items:center;
}}
[data-testid="stBaseButton-pillsActive"] p, [data-testid="stBaseButton-segmented_controlActive"] p {{color:#FFFFFF !important;}}
[data-testid="stButtonGroup"] {{gap:6px;}}
[data-testid^="stBaseButton-pills"] *, [data-testid^="stBaseButton-segmented"] * {{margin:0 !important; padding:0 !important;
  line-height:1.2 !important; font-size:13px !important;}}
[data-testid="stExpander"] details {{border:1px solid var(--garis); border-radius:var(--r-kartu); background:var(--permukaan);}}
[data-testid="stExpander"] summary p {{font-size:13px; font-weight:600;}}
/* Navigasi tab memakai warna dan tipografi yang sama dengan sistem desain Wiki Pulse. */
[data-testid="stTabs"] [role="tablist"] {{gap:8px; border-bottom:1px solid var(--garis);}}
[data-testid="stTabs"] button[role="tab"] {{color:var(--redup); font-family:Inter, sans-serif; font-size:13px; font-weight:600;}}
[data-testid="stTabs"] button[role="tab"][aria-selected="true"] {{color:var(--navy); border-bottom-color:var(--navy);}}
</style>
""", unsafe_allow_html=True)


# ==============================================================================
# FUNGSI BANTU
# ==============================================================================
def alamat_cloud():
    """Di Streamlit Community Cloud, alamat database Neon diisi di Settings > Secrets
    sebagai WIKI_DB_URL. Di laptop (Docker) tidak ada secrets, jadi pakai PostgreSQL lokal."""
    url = os.environ.get("WIKI_DB_URL")
    if url:
        return url
    try:
        # load_if_toml_exists tidak menampilkan pesan error kalau file secrets tidak ada
        if st.secrets.load_if_toml_exists():
            return st.secrets.get("WIKI_DB_URL")
    except Exception:
        pass
    return None


@st.cache_data(ttl=300, show_spinner=False)
def query(sql, params=None):
    """Jalankan query, kembalikan DataFrame (disimpan sementara 5 menit)."""
    url = alamat_cloud()
    conn = psycopg2.connect(url, connect_timeout=20) if url else psycopg2.connect(connect_timeout=10, **PG)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            kolom = [d[0] for d in cur.description]
            df = pd.DataFrame(cur.fetchall(), columns=kolom)
    finally:
        conn.close()
    # satu pintu penyaringan: setiap hasil query yang memuat judul artikel ikut disaring
    if "judul" in df.columns and len(df):
        df = df[~df["judul"].astype(str).apply(disembunyikan)].reset_index(drop=True)
    return df


def tabel_ada(nama):
    return bool(query("SELECT to_regclass(%s) IS NOT NULL AS ada", (f"public.{nama}",))["ada"].iloc[0])


def nama_topik(kode):
    return TOPIK[kode][0] if kode in TOPIK else NAMA_KHUSUS.get(kode, kode)


def warna_topik(kode):
    return TOPIK[kode][1] if kode in TOPIK else SAMAR


def disembunyikan(judul):
    return bool(POLA_DISEMBUNYIKAN.search((judul or "").replace("_", " ")))


def judul_rapi(judul):
    return html.escape(judul.replace("_", " "))


def link_wiki(judul):
    return "https://id.wikipedia.org/wiki/" + html.escape(judul, quote=True)


def angka(n, desimal=0):
    if n is None or pd.isna(n):
        return "-"
    teks = f"{float(n):,.{desimal}f}"
    return teks.replace(",", "_").replace(".", ",").replace("_", ".")


def angka_ringkas(n):
    """1.646.914 -> 1,65 jt ; 68.024 -> 68,0 rb"""
    if n is None or pd.isna(n):
        return "-", ""
    n = float(n)
    if n >= 1e6:
        return angka(n / 1e6, 2), "jt"
    if n >= 1e4:
        return angka(n / 1e3, 1), "rb"
    return angka(n), ""


def tanggal_id(t, jam=False, pendek=False):
    bulan = BULAN[t.month - 1][:3] if pendek else BULAN[t.month - 1]
    teks = f"{t.day} {bulan}" if pendek else f"{t.day} {bulan} {t.year}"
    return f"{teks}, {t:%H.%M} WIB" if jam else teks


def tampil_html(isi):
    """Kirim HTML ke Streamlit tanpa indentasi (supaya tidak dianggap blok kode)."""
    st.markdown("\n".join(baris.strip() for baris in isi.splitlines()), unsafe_allow_html=True)


def judul_kartu(judul, ket=None, kanan=None):
    return (f"<div class='kartu-judul'><h3>{judul}</h3>"
            + (f"<span class='kanan'>{kanan}</span>" if kanan else "") + "</div>"
            + (f"<div class='kartu-ket'>{ket}</div>" if ket else ""))


def badge(status):
    kata, kelas = SUASANA.get(status, SUASANA["belum_cukup_data"])
    return f"<span class='badge {kelas}'>{kata}</span>"


def chip_delta(persen, akhiran=""):
    if persen is None or pd.isna(persen):
        return ""
    kelas = "naik" if persen >= 0.5 else ("turun" if persen <= -0.5 else "datar")
    tanda = "+" if persen > 0 else ("−" if persen < 0 else "")
    return f"<span class='delta {kelas}'>{tanda}{angka(abs(persen), 1)}%</span>{akhiran}"


def kartu_metrik(label, nilai, satuan="", bawah=""):
    """Kartu metrik responsif; angka panjang boleh membungkus tanpa keluar dari kartu."""
    return (f"<div class='kartu metrik'><div class='label'>{label}</div>"
            f"<div class='angka'><span class='nilai'>{nilai}</span>"
            f"{f'<small>{satuan}</small>' if satuan else ''}</div>"
            f"<div class='bawah'>{bawah or '&nbsp;'}</div></div>")


def garis_mini(nilai, warna, tinggi=28, isi=True):
    """Sparkline SVG kecil dari deret angka."""
    nilai = [float(v) for v in nilai if pd.notna(v)]
    if len(nilai) < 2:
        return f"<svg viewBox='0 0 120 {tinggi}'></svg>"
    lo, hi = min(nilai), max(nilai)
    rentang = (hi - lo) or 1
    titik = [(i * 120 / (len(nilai) - 1), tinggi - 3 - (v - lo) / rentang * (tinggi - 6)) for i, v in enumerate(nilai)]
    garis = " ".join(f"{x:.1f},{y:.1f}" for x, y in titik)
    x_akhir, y_akhir = titik[-1]
    area = (f"<polygon points='0,{tinggi} {garis} 120,{tinggi}' fill='{warna}' opacity='.1'/>" if isi else "")
    return (f"<svg viewBox='0 0 120 {tinggi}' preserveAspectRatio='none' aria-hidden='true'>{area}"
            f"<polyline points='{garis}' fill='none' stroke='{warna}' stroke-width='1.6' "
            f"stroke-linejoin='round' vector-effect='non-scaling-stroke'/>"
            f"<circle cx='{x_akhir:.1f}' cy='{y_akhir:.1f}' r='2.4' fill='{warna}'/></svg>")


def gaya_grafik(fig, tinggi=320, mulai_nol=True, format_x="%d/%m"):
    fig.update_layout(
        height=tinggi, margin=dict(l=0, r=4, t=8, b=0),
        font=dict(family="Inter, sans-serif", color=REDUP, size=12),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, title=None, font=dict(color=TINTA)),
        hovermode="x unified", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        hoverlabel=dict(bgcolor=PERMUKAAN, bordercolor=GARIS, font=dict(family="Inter, sans-serif", color=TINTA)),
        separators=",.",
    )
    fig.update_yaxes(gridcolor=GARIS_HALUS, zeroline=False, tickformat=",d", ticks="", showline=False,
                     rangemode="tozero" if mulai_nol else "normal")
    fig.update_xaxes(showgrid=False, linecolor=GARIS, tickformat=format_x, hoverformat="%d/%m/%Y %H.%M", ticks="")
    return fig


GRAFIK_POLOS = {"displayModeBar": False}


def kartu(key):
    """Kontainer Streamlit yang tampil sebagai kartu (untuk isi yang memuat widget/grafik)."""
    return st.container(border=True, key=f"kartu-{key}")


# ==============================================================================
# SIDEBAR
# ==============================================================================
def sidebar(akhir, jumlah_jam, halaman):
    """Sidebar bersama: merek, navigasi halaman, status data, dan kontrol refresh."""
    with st.sidebar:
        tampil_html(f"""
        <div class="sb-merek">
          <svg width="36" height="36" viewBox="0 0 64 64" aria-hidden="true">
            <!-- Si Pulsi: maskot Wiki Pulse, senyumnya berupa garis detak -->
            <rect x="2" y="2" width="60" height="60" rx="22" fill="{MUSTARD}"/>
            <ellipse cx="14.5" cy="38" rx="5.5" ry="3.6" fill="{AMBER}"/>
            <ellipse cx="49.5" cy="38" rx="5.5" ry="3.6" fill="{AMBER}"/>
            <circle cx="22" cy="27" r="5.6" fill="{NAVY}"/><circle cx="42" cy="27" r="5.6" fill="{NAVY}"/>
            <circle cx="23.8" cy="25" r="1.9" fill="#FFFFFF"/><circle cx="43.8" cy="25" r="1.9" fill="#FFFFFF"/>
            <polyline points="21,41 27,41 30,35.5 34,47 37,41 43,41" fill="none" stroke="{NAVY}"
              stroke-width="3.8" stroke-linecap="round" stroke-linejoin="round"/>
          </svg>
          <div><div class="nama">Wiki Pulse</div><div class="ket">Wikipedia Indonesia</div></div>
        </div>""")

        tampil_html('<div class="sb-judul">Menu</div>')
        for page, label in halaman:
            st.page_link(page, label=label, icon=None, use_container_width=True)

        if akhir is not None:
            w = akhir + timedelta(hours=7)
            tampil_html(f"""
            <div class="sb-status">
              <div class="baris"><span class="titik-hidup"></span>Diperbarui setiap jam</div>
              <div class="nilai">{w:%H.00} WIB</div>
              <div class="ket">Data terakhir, {tanggal_id(w)}.<br>{angka(jumlah_jam)} jam sudah tercatat.</div>
            </div>""")
        if st.button("Muat ulang data", icon=":material/refresh:", use_container_width=True):
            st.cache_data.clear()
            st.rerun()
        tampil_html("""
        <div class="sb-kaki">Sumber: pageviews Wikimedia (CC0).<br>Diolah dengan Airflow, PySpark, dan
        Spark MLlib, disimpan di Parquet dan PostgreSQL.<br><br>Kelompok 8, Analisis Big Data,<br>Sains Data ITS</div>""")
    return None


def rangkum_riwayat_lonjakan(data):
    """Gabungkan status naik/melonjak yang berurutan menjadi satu kejadian per topik."""
    if data.empty:
        return pd.DataFrame()

    positif = data[data["status"].isin(["naik", "melonjak"])].copy()
    if positif.empty:
        return pd.DataFrame()

    kejadian = []
    for topik, grup in positif.groupby("topik"):
        grup = grup.sort_values("jam_utc").reset_index(drop=True)
        # Kejadian baru dimulai jika ada jeda lebih dari satu jam.
        id_kejadian = grup["jam_utc"].diff().ne(pd.Timedelta(hours=1)).cumsum()

        for _, bagian in grup.groupby(id_kejadian):
            # Rasio dan Z-score memiliki skala berbeda; jangan dicampur untuk
            # menentukan puncak. Gunakan rasio jika tersedia, selain itu Z-score.
            skor = bagian["rasio"] if bagian["rasio"].notna().any() else bagian["z_score"]
            puncak = bagian.loc[skor.idxmax()]
            kejadian.append({
                "topik": topik,
                "mulai_wib": bagian["jam_wib"].iloc[0],
                "selesai_wib": bagian["jam_wib"].iloc[-1],
                "puncak_wib": puncak["jam_wib"],
                "rasio_puncak": puncak["rasio"],
                "status_puncak": "melonjak" if (bagian["status"] == "melonjak").any() else "naik",
                "durasi_jam": len(bagian),
            })

    hasil = pd.DataFrame(kejadian)
    if not hasil.empty:
        hasil = hasil.sort_values("puncak_wib", ascending=False).reset_index(drop=True)
    return hasil


# ==============================================================================
# HALAMAN 1: PANTAUAN PER JAM
# ==============================================================================
def halaman_pantauan(akhir):
    akhir_wib = akhir + timedelta(hours=7)
    artikel = query("""SELECT judul, topik, views FROM fact_artikel_hourly
                       WHERE jam_utc = %s ORDER BY views DESC""", (akhir,))
    artikel = artikel[~artikel["judul"].apply(disembunyikan)].reset_index(drop=True)
    lonjak = query("""SELECT topik, views, baseline, z_score, rasio, status FROM mart_lonjakan_hourly
                      WHERE jam_utc = %s""", (akhir,)).set_index("topik")
    seri = query("""SELECT jam_utc, jam_wib, topik, views FROM mart_topik_hourly
                    WHERE jam_utc > %s - INTERVAL '48 hours' ORDER BY jam_utc""", (akhir,))
    log = query("SELECT baris_total, baris_idwiki FROM etl_log ORDER BY jam_utc DESC LIMIT 2")
    jam_ini = seri[seri["jam_utc"] == akhir].set_index("topik")["views"]

    tampil_html(f"""
    <div class="kepala"><div><h1>Pantauan per jam</h1>
    <div class="sub">Apa yang sedang dibaca di Wikipedia bahasa Indonesia, data pukul {akhir_wib:%H.00} WIB,
    {tanggal_id(akhir_wib)}.</div></div></div>""")

    # --- Kartu metrik -----------------------------------------------------------
    semua = seri[seri["topik"] == "semua"].sort_values("jam_utc")
    v_now = semua["views"].iloc[-1] if len(semua) else None
    v_prev = semua["views"].iloc[-2] if len(semua) > 1 else None
    p_kunjungan = (v_now / v_prev - 1) * 100 if v_prev else None
    n_heboh = int((lonjak["status"] == "melonjak").sum()) if len(lonjak) else 0
    n_ramai = int((lonjak["status"] == "naik").sum()) if len(lonjak) else 0
    bertopik = sum(float(jam_ini.get(k, 0)) for k in TOPIK)
    total = float(jam_ini.get("semua", 0)) or 1
    baris_total = log["baris_total"].iloc[0] if len(log) else None
    n_baris, s_baris = angka_ringkas(baris_total)
    tampil_html("<div class='grid-metrik'>"
                + kartu_metrik("Kunjungan jam ini", angka(v_now), "",
                               chip_delta(p_kunjungan, " dibanding jam sebelumnya"))
                + kartu_metrik("Topik di atas biasanya", f"{n_heboh + n_ramai}", f"dari {len(TOPIK)} topik",
                               f"{badge('melonjak')} {n_heboh} &nbsp; {badge('naik')} {n_ramai}")
                + kartu_metrik("Porsi pageviews bertopik", angka(bertopik / total * 100, 1), "%",
                               f"{angka(bertopik)} dari {angka(total)} kunjungan")
                + kartu_metrik("Baris disaring Spark", n_baris, s_baris,
                               f"{angka(log['baris_idwiki'].iloc[0]) if len(log) else '-'} baris milik Wikipedia Indonesia")
                + "</div>")

    # --- Sorotan + grafik -------------------------------------------------------
    kiri, kanan = st.columns([5, 7])
    with kiri:
        if len(artikel):
            top = artikel.iloc[0]
            tp = top["topik"]
            r = lonjak.loc[tp] if tp in lonjak.index else None
            rasio = (f"{angka(r['rasio'], 1)}x" if r is not None and pd.notna(r["rasio"]) else "-")
            jejak = query("""SELECT jam_utc, views FROM fact_artikel_hourly WHERE judul = %s
                             AND jam_utc > %s - INTERVAL '48 hours' ORDER BY jam_utc""", (top["judul"], akhir))
            lain = "".join(f"<a href='{link_wiki(j)}' target='_blank'>{i + 2}. {judul_rapi(j)}</a>"
                           for i, j in enumerate(artikel["judul"].iloc[1:4]))
            tampil_html(f"""
            <div class="sorotan">
              <div class="label"><span class="titik-hidup"></span>Pageviews tertinggi pukul {akhir_wib:%H.00} WIB</div>
              <div class="judul"><a href="{link_wiki(top['judul'])}" target="_blank">{judul_rapi(top['judul'])}</a></div>
              <div class="fakta">
                <div><span>Pageviews jam ini</span><b>{angka(top['views'])}</b></div>
                <div><span>Topik</span><b>{nama_topik(tp) if tp in TOPIK else 'Lainnya'}</b></div>
                <div><span>Topik vs biasanya</span><b>{rasio}</b></div>
              </div>
              {garis_mini(jejak['views'].tolist(), TINTA, tinggi=40, isi=False) if len(jejak) >= 2 else ''}
              <div class="menyusul"><span>Menyusul &nbsp;</span>{lain}</div>
            </div>""")
    with kanan, kartu("tren"):
        tampil_html(judul_kartu("Naik turunnya perhatian per topik", kanan="48 jam terakhir, WIB"))
        pilihan = [k for k in TOPIK if k in set(seri["topik"])]
        bawaan = sorted(pilihan, key=lambda k: -float(jam_ini.get(k, 0)))[:3]
        dipilih = st.pills("Topik", pilihan, selection_mode="multi", default=bawaan,
                           format_func=nama_topik, label_visibility="collapsed") or bawaan
        fig = go.Figure()
        for kode in dipilih:
            d = seri[seri["topik"] == kode]
            fig.add_trace(go.Scatter(x=d["jam_wib"], y=d["views"], name=nama_topik(kode), mode="lines",
                                     line=dict(color=warna_topik(kode), width=2.2, shape="spline", smoothing=0.5)))
        st.plotly_chart(gaya_grafik(fig, 300, format_x="%H.%M<br>%d/%m"), use_container_width=True,
                        config=GRAFIK_POLOS)

    # --- Suasana per topik (tabel) ---------------------------------------------
    baris = []
    for kode in TOPIK:
        d = seri[seri["topik"] == kode]
        if d.empty:
            continue
        status = lonjak.loc[kode, "status"] if kode in lonjak.index else "belum_cukup_data"
        rasio = lonjak.loc[kode, "rasio"] if kode in lonjak.index else None
        teratas = artikel[artikel["topik"] == kode].head(1)
        art = (f"<a href='{link_wiki(teratas['judul'].iloc[0])}' target='_blank'>{judul_rapi(teratas['judul'].iloc[0])}</a>"
               if len(teratas) else "<span class='redup'>-</span>")
        baris.append(
            f"<tr><td><span class='topik'><i style='background:{warna_topik(kode)}'></i>"
            f"<b style='color:{TINTA}; font-weight:600'>{nama_topik(kode)}</b></span></td>"
            f"<td>{badge(status)}</td>"
            f"<td class='angka'>{angka(d['views'].iloc[-1])}</td>"
            f"<td class='angka'>{angka(rasio, 1) + 'x' if rasio is not None and pd.notna(rasio) else '-'}</td>"
            f"<td>{garis_mini(d['views'].tolist(), AMBER if status == 'melonjak' else NAVY)}</td>"
            f"<td class='judul potong'>{art}</td></tr>")
    tampil_html(f"""
    <div class="kartu">{judul_kartu("Suasana per topik",
        "Pageviews jam ini dibandingkan jam yang sama selama 7 hari terakhir. Selama data belum cukup, "
        "pembandingnya 24 jam terakhir.")}
    <div class="gulir"><table class="tabel"><thead><tr><th>Topik</th><th>Suasana</th><th class="kanan">Pageviews jam ini</th>
    <th class="kanan">Dibanding biasa</th><th>48 jam terakhir</th><th>Artikel teratas</th></tr></thead>
    <tbody>{''.join(baris)}</tbody></table></div>
    <div class="kartu-catatan">Heboh: jauh di atas biasanya (z-score 3 ke atas dan minimal 1,5x).
    Ramai: di atas biasanya. Tenang: normal. Sepi: di bawah biasanya.</div></div>""")

    # --- Riwayat lonjakan perhatian --------------------------------------------
    histori_lonjakan = query("""SELECT jam_utc, jam_wib, topik, views, rasio, z_score, status
                               FROM mart_lonjakan_hourly
                               WHERE jam_utc > %s - INTERVAL '7 days' AND jam_utc <= %s
                               ORDER BY topik, jam_utc""", (akhir, akhir))
    arsip_lonjakan = rangkum_riwayat_lonjakan(histori_lonjakan)

    if arsip_lonjakan.empty:
        tampil_html(f"""
        <div class="kartu">{judul_kartu("Riwayat lonjakan perhatian", kanan="7 hari terakhir")}
        <div class="kartu-catatan">Belum ada topik dengan status Ramai atau Heboh dalam periode ini.</div></div>""")
    else:
        rows_arsip = "".join(
            f"<tr>"
            f"<td><span class='topik'><i style='background:{warna_topik(r['topik'])}'></i>"
            f"<b style='color:{TINTA}; font-weight:600'>{nama_topik(r['topik'])}</b></span></td>"
            f"<td>{tanggal_id(r['mulai_wib'], jam=True, pendek=True)}<br>"
            f"<span class='redup'>s.d. {tanggal_id(r['selesai_wib'], jam=True, pendek=True)}</span></td>"
            f"<td>{tanggal_id(r['puncak_wib'], jam=True, pendek=True)}</td>"
            f"<td>{badge(r['status_puncak'])}</td>"
            f"<td class='angka'>{angka(r['rasio_puncak'], 1)}x</td>"
            f"<td class='angka'>{angka(r['durasi_jam'])} jam</td>"
            f"</tr>"
            for _, r in arsip_lonjakan.iterrows()
        )
        tampil_html(f"""
        <div class="kartu">{judul_kartu(
            "Riwayat lonjakan perhatian",
            "Kejadian Ramai dan Heboh selama 7 hari terakhir. Jam berurutan pada topik yang sama "
            "digabung sebagai satu kejadian.",
            kanan=f"{len(arsip_lonjakan)} kejadian"
        )}
        <div class="gulir"><table class="tabel"><thead><tr>
          <th>Topik</th><th>Periode kejadian</th><th>Puncak</th><th>Status</th>
          <th class="kanan">Peningkatan tertinggi</th><th class="kanan">Durasi tercatat</th>
        </tr></thead><tbody>{rows_arsip}</tbody></table></div>
        <div class="kartu-catatan">Peningkatan tertinggi menunjukkan rasio pageviews terhadap baseline pada jam puncak. 
        Durasi dihitung dari jumlah catatan jam berurutan dengan status Ramai atau Heboh.</div></div>""")

    # --- Ranking + peta panas ---------------------------------------------------
    kiri, kanan = st.columns([5, 7])
    with kiri:
        maks = float(artikel["views"].head(10).max()) if len(artikel) else 1
        rows = "".join(
            f"<tr><td class='no'>{i + 1}</td><td class='judul'><a href='{link_wiki(r['judul'])}' target='_blank'>"
            f"{judul_rapi(r['judul'])}</a></td><td><span class='topik'><i style='background:{warna_topik(r['topik'])}'></i>"
            f"{nama_topik(r['topik']) if r['topik'] in TOPIK else 'Lainnya'}</span></td>"
            f"<td class='angka'>{angka(r['views'])}</td></tr>"
            for i, r in artikel.head(10).iterrows())
        tampil_html(f"""
        <div class="kartu" style="height:100%">{judul_kartu("10 artikel teratas", kanan=f"pukul {akhir_wib:%H.00} WIB")}
        <table class="tabel"><thead><tr><th>#</th><th>Artikel</th><th>Topik</th><th class="kanan">Pageviews</th></tr></thead>
        <tbody>{rows}</tbody></table></div>""")
    with kanan, kartu("panas"):
        tampil_html(judul_kartu("Peta panas per jam",
                                "Makin pekat berarti topik itu makin ramai dibanding rata-ratanya sendiri "
                                "dalam 48 jam terakhir."))
        d = seri[seri["topik"].isin(TOPIK)].copy()
        if len(d):
            d["indeks"] = d["views"] / d.groupby("topik")["views"].transform("mean")
            urut = [k for k in reversed(list(TOPIK)) if k in set(d["topik"])]
            pv = d.pivot_table(index="topik", columns="jam_wib", values="indeks").reindex(urut)
            asli = d.pivot_table(index="topik", columns="jam_wib", values="views").reindex(urut)
            fig2 = go.Figure(go.Heatmap(
                z=pv.values, x=pv.columns, y=[nama_topik(k) for k in pv.index], customdata=asli.values,
                colorscale=[[0, "#F4F5F5"], [0.4, "#F6EDB0"], [0.7, MUSTARD], [1, AMBER]],
                zmin=0.5, zmax=2.0, xgap=3, ygap=3, showscale=False,
                hovertemplate="%{y}<br>%{x|%d/%m %H.%M} WIB<br>%{customdata:,.0f} pageviews"
                              "<br>%{z:.1f}x rata-ratanya<extra></extra>"))
            gaya_grafik(fig2, 430, format_x="%H.%M<br>%d/%m")
            fig2.update_layout(hovermode="closest")
            fig2.update_yaxes(gridcolor="rgba(0,0,0,0)", tickformat=None, tickfont=dict(color=TINTA))
            st.plotly_chart(fig2, use_container_width=True, config=GRAFIK_POLOS)

    # --- Porsi + volume data ----------------------------------------------------
    kiri, kanan = st.columns([5, 7])
    with kiri:
        aktif = sorted([k for k in TOPIK if float(jam_ini.get(k, 0)) > 0], key=lambda k: -float(jam_ini.get(k, 0)))
        segmen = "".join(f"<div style='flex:{float(jam_ini[k]):.0f}; background:{warna_topik(k)}' "
                         f"title='{nama_topik(k)}: {angka(jam_ini[k])}'></div>" for k in aktif)
        batang = "".join(
            f"<div class='batang'><span>{nama_topik(k)}</span><div class='jalur'><div class='isi' "
            f"style='width:{float(jam_ini[k]) / bertopik * 100:.1f}%; background:{warna_topik(k)}'></div></div>"
            f"<span class='nilai'>{angka(float(jam_ini[k]) / bertopik * 100, 1)}%</span></div>" for k in aktif)
        tampil_html(f"""
        <div class="kartu" style="height:100%">{judul_kartu("Pembagian pageviews bertopik",
            f"{angka(bertopik)} pageviews jam ini tercatat pada artikel yang masuk salah satu dari 8 topik.")}
        <div class="porsi">{segmen}</div><div style="margin-top:12px">{batang}</div></div>""")
    with kanan, kartu("volume"):
        tampil_html(judul_kartu("Data yang diolah Spark setiap jam",
                                "Spark membaca file pageviews seluruh wiki di dunia, lalu menyaring "
                                "Wikipedia bahasa Indonesia saja."))
        vol = query("""SELECT jam_utc + INTERVAL '7 hours' AS jam_wib, baris_total, baris_idwiki
                       FROM etl_log ORDER BY jam_utc DESC LIMIT 48""").sort_values("jam_wib")
        fig3 = go.Figure()
        fig3.add_trace(go.Bar(x=vol["jam_wib"], y=vol["baris_total"], name="Semua wiki di dunia",
                              marker_color="#C9D6EA"))
        fig3.add_trace(go.Bar(x=vol["jam_wib"], y=vol["baris_idwiki"], name="Wikipedia Indonesia",
                              marker_color=NAVY))
        fig3.update_layout(barmode="overlay", bargap=0.25)
        st.plotly_chart(gaya_grafik(fig3, 250, format_x="%H.%M<br>%d/%m"), use_container_width=True,
                        config=GRAFIK_POLOS)

    # Fitur eksplorasi dan diagnostik ditempatkan pada halaman yang sama agar
    # navigasi lama tetap utuh.
    panel_eksplorasi_artikel(artikel, akhir)
    panel_kesehatan_data(akhir)


def panel_eksplorasi_artikel(artikel, akhir, judul_pilihan=None):
    """Penelusuran histori artikel dan pembagian perangkat dari data per jam."""
    with st.expander("Eksplorasi histori artikel", expanded=False):
        pilihan = (list(judul_pilihan) if judul_pilihan is not None
                   else artikel["judul"].dropna().drop_duplicates().head(100).tolist())
        if not pilihan:
            st.info("Belum ada artikel yang dapat dieksplorasi pada jam ini.")
            return

        c_artikel, c_periode = st.columns([4, 1], vertical_alignment="center")
        with c_artikel:
            judul = st.selectbox(
                "Pilih artikel",
                pilihan,
                format_func=lambda nilai: nilai.replace("_", " "),
                key="eksplorasi_judul_artikel",
            )
        with c_periode:
            periode = st.segmented_control(
                "Periode", ["24 jam", "48 jam", "72 jam"], default="48 jam",
                label_visibility="collapsed", key="eksplorasi_periode_artikel",
            ) or "48 jam"

        jam = {"24 jam": 24, "48 jam": 48, "72 jam": 72}[periode]
        detail = query("""SELECT jam_wib, views, views_desktop, views_mobile
                          FROM fact_artikel_hourly
                          WHERE judul = %s
                            AND jam_utc > %s - (%s * INTERVAL '1 hour')
                            AND jam_utc <= %s
                          ORDER BY jam_utc""", (judul, akhir, jam, akhir))
        if detail.empty:
            st.info("Belum tersedia histori untuk artikel ini pada periode yang dipilih.")
            return

        ringkasan = summarize_article_history(detail)
        tampil_html(
            "<div class='grid-metrik'>"
            + kartu_metrik("Total pageviews", angka(ringkasan["total_pageviews"]))
            + kartu_metrik("Rata-rata per jam", angka(ringkasan["rata_pageviews_per_jam"]))
            + kartu_metrik("Jam paling ramai", angka(ringkasan["pageviews_puncak"]), "pageviews",
                           tanggal_id(ringkasan["jam_puncak"], jam=True, pendek=True))
            + kartu_metrik("Porsi mobile", angka(ringkasan["porsi_mobile"], 1)
                           if ringkasan["porsi_mobile"] is not None else "-", "%")
            + "</div>"
        )

        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=detail["jam_wib"], y=detail["views"], name="Total pageviews",
            mode="lines", line=dict(color=NAVY, width=2.4),
        ))
        fig.add_trace(go.Scatter(
            x=detail["jam_wib"], y=detail["views_desktop"], name="Desktop",
            mode="lines", line=dict(color=BIRU_MUDA, width=1.5, dash="dot"),
        ))
        fig.add_trace(go.Scatter(
            x=detail["jam_wib"], y=detail["views_mobile"], name="Mobile",
            mode="lines", line=dict(color=AMBER, width=1.5, dash="dot"),
        ))
        st.plotly_chart(
            gaya_grafik(fig, 280, format_x="%H.%M<br>%d/%m"),
            use_container_width=True, config=GRAFIK_POLOS,
        )
        st.caption(
            f"Histori yang tersedia: {ringkasan['jumlah_catatan']:,} catatan jam. "
            "Artikel diambil dari daftar artikel yang tercatat pada jam terakhir; "
            "ketersediaan histori mengikuti retensi data dashboard."
        )
        nama_file = re.sub(r"[^A-Za-z0-9_-]+", "_", judul).strip("_")[:70] or "artikel"
        st.download_button(
            "Unduh histori artikel (CSV)",
            data=detail.to_csv(index=False).encode("utf-8-sig"),
            file_name=f"wiki_pulse_{nama_file}_{jam}jam.csv",
            mime="text/csv",
            key="unduh_histori_artikel",
        )


def panel_kesehatan_data(akhir):
    """Periksa keterkinian dan kelengkapan data hourly tanpa mengubah pipeline."""
    with st.expander("Kesehatan dan cakupan data", expanded=False):
        log = query("""SELECT jam_utc, baris_total, baris_idwiki, diproses_pada
                      FROM etl_log
                      WHERE jam_utc > %s - INTERVAL '48 hours' AND jam_utc <= %s
                      ORDER BY jam_utc""", (akhir, akhir))
        waktu_db = query("SELECT NOW() AT TIME ZONE 'UTC' AS sekarang_utc")
        sekarang = pd.Timestamp(waktu_db["sekarang_utc"].iloc[0])
        akhir_ts = pd.Timestamp(akhir)
        # Data berlabel jam 16.00 berisi kunjungan 16.00-17.00, jadi umurnya dihitung dari
        # akhir jam itu (17.00), bukan dari awalnya.
        umur_menit = max(0.0, (sekarang - (akhir_ts + timedelta(hours=1))).total_seconds() / 60)

        recorded = log["jam_utc"] if len(log) else []
        ekspektasi, hilang = hourly_data_gaps(akhir_ts, recorded, window_hours=48)
        cakupan = (len(ekspektasi) - len(hilang)) / len(ekspektasi) * 100
        baris_total = float(log["baris_total"].iloc[-1]) if len(log) else None
        baris_idwiki = float(log["baris_idwiki"].iloc[-1]) if len(log) else None
        pemrosesan = pd.to_datetime(log["diproses_pada"], errors="coerce").max() if len(log) else None

        if umur_menit <= 240:
            status_segar = "Segar"
        elif umur_menit <= 360:
            status_segar = "Terlambat"
        else:
            status_segar = "Perlu diperiksa"
        waktu_proses = tanggal_id(pemrosesan + timedelta(hours=7), jam=True) if pemrosesan is not None else "Belum tercatat"
        tampil_html(
            "<div class='grid-metrik'>"
            + kartu_metrik("Status data", status_segar, "",
                           f"Data jam terakhir selesai {angka(umur_menit, 0)} menit lalu")
            + kartu_metrik("Cakupan 48 jam", angka(cakupan, 1), "%",
                           f"{len(ekspektasi) - len(hilang)} dari 48 jam tersedia")
            + kartu_metrik("Baris sumber terakhir", angka(baris_total), "",
                           f"{angka(baris_idwiki)} baris Wikipedia Indonesia" if baris_idwiki is not None else "-")
            + kartu_metrik("Waktu pemrosesan terakhir", waktu_proses)
            + "</div>"
        )
        if len(hilang):
            daftar_hilang = ", ".join(tanggal_id(pd.Timestamp(t) + timedelta(hours=7), jam=True, pendek=True) for t in hilang[:8])
            tambahan = f" dan {len(hilang) - 8} jam lainnya" if len(hilang) > 8 else ""
            st.warning(f"Terdapat {len(hilang)} jam tanpa catatan ETL dalam jendela 48 jam: {daftar_hilang}{tambahan}.")
        else:
            st.success("Tidak ditemukan jam yang hilang dalam jendela pemeriksaan 48 jam.")
        st.caption(
            "Pemeriksaan menggunakan etl_log dan waktu database. Status Segar berarti "
            "jam data terbaru berakhir paling lama 240 menit lalu (Wikimedia biasanya menerbitkan data sekitar 3 jam setelah jamnya berakhir); ini mengukur keterkinian data, "
            "bukan keberhasilan seluruh task Airflow."
        )


# ==============================================================================
# HALAMAN 2: PERKIRAAN 7 HARI
# ==============================================================================
def halaman_perkiraan(evaluasi):
    urutan = ["semua"] + list(TOPIK)
    tersedia = [t for t in urutan if t in set(evaluasi["topik"])]
    dibuat = evaluasi["dibuat_pada"].max() + timedelta(hours=7)

    tampil_html(f"""
    <div class="kepala"><div><h1>Perkiraan 7 hari</h1>
    <div class="sub">Perkiraan jumlah pageviews harian per topik dari Spark MLlib. Model dilatih ulang setiap
    Senin, terakhir {tanggal_id(dibuat, jam=True)}.</div></div></div>""")
    topik = st.pills("Topik", tersedia, default="semua" if "semua" in tersedia else tersedia[0],
                     format_func=lambda t: "Semua topik" if t == "semua" else nama_topik(t),
                     label_visibility="collapsed", key="topik_perkiraan") or tersedia[0]

    baris_terbaik = evaluasi[(evaluasi["topik"] == topik) & evaluasi["terbaik"]]
    model = baris_terbaik["model"].iloc[0] if len(baris_terbaik) else "gbt"
    mape = float(baris_terbaik["mape"].iloc[0]) if len(baris_terbaik) else None
    depan = query("""SELECT tanggal, prediksi FROM mart_forecast_daily
                     WHERE topik = %s AND model = %s AND jenis = 'masa_depan' ORDER BY tanggal""",
                  (topik, model))
    depan["prediksi"] = pd.to_numeric(depan["prediksi"], errors="coerce")
    uji = query("""SELECT tanggal, prediksi, aktual, fold FROM mart_forecast_daily
                   WHERE topik = %s AND model = %s AND jenis = 'uji' ORDER BY tanggal""",
                (topik, model))
    if len(uji):
        uji["prediksi"] = pd.to_numeric(uji["prediksi"], errors="coerce")
        uji["aktual"] = pd.to_numeric(uji["aktual"], errors="coerce")
    depan, info_rentang = empirical_forecast_band(uji, depan)
    pekan_lalu = query("""SELECT AVG(views) AS v FROM fact_topik_daily WHERE topik = %s
                          AND tanggal > (SELECT MAX(tanggal) FROM fact_topik_daily) - 7""",
                       (topik,))["v"].iloc[0]
    rata = depan["prediksi"].mean() if len(depan) else None
    selisih = (rata / float(pekan_lalu) - 1) * 100 if rata and pekan_lalu else None

    n_rata, s_rata = angka_ringkas(rata)
    n_total, s_total = angka_ringkas(depan["prediksi"].sum() if len(depan) else None)
    puncak = depan.loc[depan["prediksi"].idxmax()] if len(depan) else None
    t_puncak = pd.Timestamp(puncak["tanggal"]) if puncak is not None else None
    tampil_html("<div class='grid-metrik'>"
                + kartu_metrik("Rata-rata pageviews per hari", n_rata, s_rata,
                               chip_delta(selisih, " dibanding 7 hari terakhir"))
                + kartu_metrik("Total 7 hari ke depan", n_total, s_total,
                               f"{angka(depan['prediksi'].sum()) if len(depan) else '-'} kunjungan")
                + kartu_metrik("Hari paling ramai", HARI[t_puncak.weekday()] if t_puncak is not None else "-",
                               tanggal_id(t_puncak, pendek=True) if t_puncak is not None else "",
                               f"{angka(puncak['prediksi']) if puncak is not None else '-'} pageviews")
                + kartu_metrik("Rata-rata meleset", angka(mape, 1), "%",
                               f"model {NAMA_MODEL.get(model, model)}")
                + "</div>")

    # --- Grafik ---------------------------------------------------------------
    with kartu("perkiraan"):
        g1, g2 = st.columns([3, 2], vertical_alignment="center")
        with g1:
            tampil_html(judul_kartu("Histori dan perkiraan",
                                    "Garis putus-putus adalah tebakan model saat diuji pada data yang sudah terjadi."))
        with g2:
            rentang = st.segmented_control("Rentang", ["3 bulan", "1 tahun", "Sejak 2020"], default="3 bulan",
                                           label_visibility="collapsed", key="rentang") or "3 bulan"
        hari = {"3 bulan": 90, "1 tahun": 365, "Sejak 2020": 4000}[rentang]
        hist = query("""SELECT tanggal, views FROM fact_topik_daily WHERE topik = %s
                        AND tanggal > (SELECT MAX(tanggal) FROM fact_topik_daily) - %s ORDER BY tanggal""",
                     (topik, hari))
        fig = go.Figure()
        if len(depan):
            fig.add_vrect(x0=depan["tanggal"].min() - timedelta(hours=12),
                          x1=depan["tanggal"].max() + timedelta(hours=12),
                          fillcolor=AMBER_50, opacity=1, line_width=0, layer="below")
        fig.add_trace(go.Scatter(x=hist["tanggal"], y=hist["views"], name="Pageviews aktual",
                                 line=dict(color=NAVY, width=1.4 if hari > 365 else 2)))
        if hari <= 365 and len(uji):
            fig.add_trace(go.Scatter(x=uji["tanggal"], y=uji["prediksi"],
                                     name="Tebakan saat diuji", line=dict(color=SAMAR, dash="dot", width=1.6)))
        if info_rentang and len(depan):
            fig.add_trace(go.Scatter(
                x=depan["tanggal"], y=depan["batas_bawah"], mode="lines",
                line=dict(width=0), hoverinfo="skip", showlegend=False,
            ))
            fig.add_trace(go.Scatter(
                x=depan["tanggal"], y=depan["batas_atas"], mode="lines",
                line=dict(width=0), fill="tonexty", fillcolor="rgba(233,173,23,0.18)",
                name="Rentang indikatif 80%",
                hovertemplate="Batas atas: %{y:,.0f}<extra></extra>",
            ))
        if len(depan):
            fig.add_trace(go.Scatter(x=depan["tanggal"], y=depan["prediksi"], name="Perkiraan 7 hari",
                                     mode="lines+markers", line=dict(color=AMBER, width=3),
                                     marker=dict(size=7, color=AMBER, line=dict(color=TINTA, width=1))))
        st.plotly_chart(gaya_grafik(fig, 380, mulai_nol=False), use_container_width=True, config=GRAFIK_POLOS)
        if info_rentang:
            st.caption(
                f"Rentang indikatif 80% dihitung dari kuantil ke-10 hingga ke-90 rasio "
                f"aktual/prediksi pada {info_rentang['jumlah_observasi']} observasi backtest "
                "model terpilih. Rentang ini empiris, bukan jaminan atau interval probabilistik."
            )
        else:
            st.caption(
                "Rentang ketidakpastian belum ditampilkan karena jumlah observasi backtest "
                "valid belum mencukupi."
            )

    # --- Per hari + faktor ---------------------------------------------------
    kiri, kanan = st.columns([5, 7])
    with kiri:
        rows = ""
        if len(depan):
            maks = depan["prediksi"].max()
            for _, r in depan.iterrows():
                t = pd.Timestamp(r["tanggal"])
                warna = BIRU_MUDA if t.weekday() >= 5 else NAVY
                rows += (f"<tr><td><b style='font-weight:600'>{HARI[t.weekday()]}</b> "
                         f"<span class='redup'>{tanggal_id(t, pendek=True)}</span></td>"
                         f"<td style='width:45%'><div class='batang' style='grid-template-columns:1fr; padding:0'>"
                         f"<div class='jalur'><div class='isi' style='width:{r['prediksi'] / maks * 100:.0f}%; "
                         f"background:{warna}'></div></div></div></td>"
                         f"<td class='angka'>{angka(r['prediksi'])}</td></tr>")
        tampil_html(f"""
        <div class="kartu" style="height:100%">{judul_kartu("Perkiraan per hari", kanan="pageviews")}
        <table class="tabel"><tbody>{rows}</tbody></table>
        <div class="kartu-catatan">Batang lebih muda menandai Sabtu dan Minggu, saat pageviews biasanya turun.</div></div>""")
    with kanan:
        fi = query("""SELECT fitur, importance FROM mart_feature_importance
                      WHERE fitur NOT LIKE 'topik=%%' ORDER BY importance DESC LIMIT 8""")
        isi = ""
        if len(fi):
            # Denominator sama dengan delapan fitur yang benar-benar divisualisasikan.
            total = float(pd.to_numeric(fi["importance"], errors="coerce").sum()) or 1
            maks = float(fi["importance"].max()) or 1
            isi = "".join(
                f"<div class='batang'><span>{html.escape(NAMA_FITUR.get(r['fitur'], r['fitur']))}</span><div class='jalur'>"
                f"<div class='isi' style='width:{float(r['importance']) / maks * 100:.0f}%'></div></div>"
                f"<span class='nilai'>{float(r['importance']) / total * 100:.0f}%</span></div>"
                for _, r in fi.iterrows())
        fitur_teratas = NAMA_FITUR.get(fi.iloc[0]["fitur"], fi.iloc[0]["fitur"]) if len(fi) else None
        keterangan_fi = (
            f"Fitur dengan bobot tertinggi pada model GBT: {html.escape(str(fitur_teratas))}. "
            "Persentase dinormalisasi di antara delapan fitur historis dan kalender yang ditampilkan."
            if fitur_teratas else "Feature importance belum tersedia untuk model GBT."
        )
        tampil_html(f"""
        <div class="kartu" style="height:100%">{judul_kartu("Yang paling memengaruhi perkiraan", keterangan_fi)}
        <div style="margin-top:12px">{isi}</div></div>""")

    # --- Rapor model ------------------------------------------------------------
    model_urut = [m for m in NAMA_MODEL if m in set(evaluasi["model"])]
    kepala = "".join(f"<th class='kanan'>{NAMA_MODEL[m]}</th>" for m in model_urut)
    rows = ""
    for t in ["SEMUA_TOPIK"] + tersedia:
        d = evaluasi[evaluasi["topik"] == t].set_index("model")
        if d.empty:
            continue
        terkecil = d["mape"].astype(float).min()
        sel = "".join(
            f"<td class='angka{' juara' if float(d.loc[m, 'mape']) == terkecil else ''}'>{angka(d.loc[m, 'mape'], 1)}%</td>"
            if m in d.index else "<td class='angka'>-</td>" for m in model_urut)
        kelas = " class='terbaik'" if t == "SEMUA_TOPIK" else (" class='pilih'" if t == topik else "")
        rows += f"<tr{kelas}><td>{nama_topik(t)}</td>{sel}</tr>"
    rincian = evaluasi[evaluasi["topik"] == topik].copy()
    rincian_rows = "".join(
        f"<tr class='{'terbaik' if bool(r['terbaik']) else ''}'>"
        f"<td>{NAMA_MODEL.get(r['model'], html.escape(str(r['model'])))}</td>"
        f"<td class='angka'>{angka(r['mape'], 1)}%</td>"
        f"<td class='angka'>{angka(r['mae'])}</td>"
        f"<td class='angka'>{angka(r['rmse'])}</td>"
        f"<td class='angka'>{angka(r['n_hari'])}</td></tr>"
        for _, r in rincian.sort_values("mape").iterrows()
    )
    tampil_html(f"""
    <div class="kartu">{judul_kartu("Rapor model",
        "Rata-rata meleset (MAPE). Diuji 8 kali dengan walk-forward: setiap kali model hanya belajar dari data "
        "sebelum minggu yang diuji. Makin kecil makin baik.")}
    <div class="gulir"><table class="tabel"><thead><tr><th>Topik</th>{kepala}</tr></thead><tbody>{rows}</tbody></table></div>
    <div class="kartu-judul" style="margin-top:20px"><h3>Rincian evaluasi untuk {html.escape(nama_topik(topik))}</h3></div>
    <div class="gulir"><table class="tabel"><thead><tr><th>Model</th><th class="kanan">MAPE</th>
      <th class="kanan">MAE</th><th class="kanan">RMSE</th><th class="kanan">Hari uji</th></tr></thead>
      <tbody>{rincian_rows}</tbody></table></div>
    <div class="kartu-catatan">MAE dan RMSE dinyatakan dalam pageviews harian. Baris yang disorot merupakan model terbaik berdasarkan MAPE.</div>
    </div>""")
    with st.expander("Cara membaca perkiraan ini"):
        st.markdown("""
- **Yang diperkirakan:** total pageviews harian seluruh artikel dalam satu topik, 7 hari ke depan.
- **Tiga model dibandingkan:** *Seasonal naive* (sama dengan minggu lalu, sebagai pembanding),
  *Linear Regression*, dan *Gradient Boosted Trees*. Angka utama memakai model yang paling sedikit meleset
  untuk topik terpilih.
- **Keterbatasan:** topik yang dipicu berita (bencana, olahraga, hukum) sulit diperkirakan karena
  kejadiannya mendadak. Kejadian seperti itu ditangkap oleh halaman Topik & Lonjakan.
""")


    panel_forecast_diagnostics(evaluasi, topik, model, uji)


def panel_forecast_diagnostics(evaluasi, topik, model, uji):
    """Analisis error harian dan perbandingan forecast lintas topik."""
    kiri, kanan = st.columns([5, 7])
    with kiri, kartu("forecast-errors"):
        tampil_html(judul_kartu("Analisis kesalahan prediksi", "Kesalahan dihitung dari observasi walk-forward untuk model terpilih."))
        if uji.empty:
            st.info("Data backtest belum tersedia untuk model ini.")
        else:
            d = uji.copy()
            d["aktual"] = pd.to_numeric(d["aktual"], errors="coerce")
            d["prediksi"] = pd.to_numeric(d["prediksi"], errors="coerce")
            d = d.dropna(subset=["aktual", "prediksi"])
            d = d[d["aktual"] != 0].copy()
            d["error_absolut"] = (d["aktual"] - d["prediksi"]).abs()
            d["ape"] = d["error_absolut"] / d["aktual"] * 100
            d = d.dropna(subset=["ape"])
            if d.empty:
                st.info("Tidak ada observasi aktual nonzero yang dapat digunakan untuk menghitung APE.")
            else:
                tampil_html(
                    "<div class='grid-metrik'>"
                    + kartu_metrik("MAPE observasi", angka(d["ape"].mean(), 1), "%")
                    + kartu_metrik("MAE observasi", angka(d["error_absolut"].mean()))
                    + kartu_metrik("RMSE observasi", angka((d["error_absolut"].pow(2).mean()) ** 0.5))
                    + kartu_metrik("Observasi", angka(len(d)), "hari")
                    + "</div>"
                )
                terburuk = d.sort_values("ape", ascending=False).head(8)
                rows = "".join(
                    f"<tr><td>{tanggal_id(pd.Timestamp(r['tanggal']))}</td><td class='angka'>{angka(r['aktual'])}</td>"
                    f"<td class='angka'>{angka(r['prediksi'])}</td><td class='angka'>{angka(r['ape'], 1)}%</td>"
                    f"<td class='angka'>{angka(r['error_absolut'])}</td></tr>"
                    for _, r in terburuk.iterrows()
                )
                tampil_html("<div class='kartu-judul' style='margin-top:12px'><h3>Hari dengan kesalahan relatif terbesar</h3></div>"
                            "<div class='gulir'><table class='tabel'><thead><tr><th>Tanggal</th><th class='kanan'>Aktual</th><th class='kanan'>Prediksi</th>"
                            "<th class='kanan'>APE</th><th class='kanan'>Error absolut</th></tr></thead>"
                            f"<tbody>{rows}</tbody></table></div>")
                st.caption("APE harian tidak dihitung saat aktual = 0. Ringkasan ini dihitung dari baris uji yang tersimpan dan dapat berbeda dari MAPE fold pada rapor model.")

    with kanan, kartu("forecast-topic-comparison"):
        tampil_html(judul_kartu("Perbandingan prediksi antar-topik", "Menggunakan model terbaik per topik berdasarkan evaluasi MAPE yang tersimpan."))
        lintas = query("""SELECT f.tanggal, f.topik, f.prediksi, f.model
                         FROM mart_forecast_daily f
                         JOIN mart_evaluasi_model e
                           ON e.topik = f.topik AND e.model = f.model AND e.terbaik = TRUE
                         WHERE f.jenis = 'masa_depan' AND f.topik <> 'SEMUA_TOPIK'
                         ORDER BY f.tanggal, f.topik""")
        lintas = lintas[lintas["topik"].isin(TOPIK)] if not lintas.empty else lintas
        if lintas.empty:
            st.info("Prediksi lintas topik belum tersedia.")
        else:
            ada_topik = [k for k in TOPIK if k in set(lintas["topik"])]
            default = ada_topik[:4]
            dipilih_lintas = st.pills("Topik", ada_topik, selection_mode="multi", default=default,
                                      format_func=nama_topik, label_visibility="collapsed",
                                      key="forecast_topic_comparison") or default
            fig = go.Figure()
            for kode in dipilih_lintas:
                z = lintas[lintas["topik"] == kode]
                fig.add_trace(go.Scatter(x=z["tanggal"], y=z["prediksi"], name=nama_topik(kode),
                                         mode="lines+markers", line=dict(color=warna_topik(kode), width=2)))
            st.plotly_chart(gaya_grafik(fig, 280, format_x="%d/%m"), use_container_width=True, config=GRAFIK_POLOS)
            st.caption("Skala pageviews berbeda antar-topik. Grafik ini menampilkan nilai prediksi absolut, bukan nilai yang dinormalisasi.")


# ==============================================================================
# TAB DASHBOARD: enam modul analisis
# ============================================================================
def judul_halaman(judul, deskripsi):
    tampil_html(
        f"<div class='kepala'><div><h1>{html.escape(judul)}</h1>"
        f"<div class='sub'>{deskripsi}</div></div></div>"
    )


HOST_GAMBAR_WIKIMEDIA = {"upload.wikimedia.org", "thumb.wikimedia.org"}


@st.cache_data(ttl=24 * 60 * 60, show_spinner=False)
def ambil_overview_wikipedia(judul: str) -> dict:
    """Ambil ringkasan, gambar, kategori, dan metadata artikel dari Wikipedia ID.

    Cache 24 jam membatasi permintaan berulang. Setiap endpoint bersifat opsional:
    jika metadata tertentu gagal, bagian lain tetap dapat ditampilkan.
    """
    judul_asli = str(judul or "").replace("_", " ").strip()
    hasil = {
        "title": judul_asli,
        "description": "",
        "extract": "",
        "thumbnail": None,
        "thumbnail_data": None,
        "page_url": "https://id.wikipedia.org/wiki/" + quote(judul_asli.replace(" ", "_"), safe="()_"),
        "categories": [],
        "edit_count": None,
        "edit_limit": False,
        "last_edited": None,
        "word_count": None,
        "available": False,
    }
    if not judul_asli:
        return hasil

    title_path = quote(judul_asli.replace(" ", "_"), safe="()_-")
    headers = {
        "User-Agent": "WikiPulseDashboard/1.0 (https://github.com/nbccha/wikipulse)",
        "Accept": "application/json, text/html;q=0.9, */*;q=0.8",
    }

    def get_bytes(url: str, accept: str = "application/json", limit: int = 4 * 1024 * 1024):
        request_headers = dict(headers)
        request_headers["Accept"] = accept
        req = Request(url, headers=request_headers)
        with urlopen(req, timeout=5) as response:
            return response.read(limit + 1), response.headers.get("Content-Type", "")

    # Summary API: judul kanonis, deskripsi, cuplikan pembuka, gambar, dan URL artikel.
    try:
        raw, _ = get_bytes(f"https://id.wikipedia.org/api/rest_v1/page/summary/{title_path}")
        if len(raw) <= 4 * 1024 * 1024:
            summary = json.loads(raw.decode("utf-8"))
            if summary.get("type") not in {"not_found", "no-extract"}:
                hasil["available"] = True
                hasil["title"] = summary.get("title") or judul_asli
                hasil["description"] = str(summary.get("description") or "").strip()
                hasil["extract"] = str(summary.get("extract") or "").strip()
                hasil["thumbnail"] = (
                    summary.get("thumbnail", {}).get("source")
                    or summary.get("originalimage", {}).get("source")
                )
                desktop = summary.get("content_urls", {}).get("desktop", {})
                hasil["page_url"] = desktop.get("page") or hasil["page_url"]
                # Unduh dan validasi thumbnail Wikipedia di server sebelum dirender.
                # Hanya host gambar resmi Wikimedia yang diterima agar gambar tetap
                # terikat pada metadata artikel yang dikembalikan Summary API.
                # Sejak akhir 2026 thumbnail disajikan dari thumb.wikimedia.org.
                if hasil["thumbnail"]:
                    parsed_thumbnail = urlparse(str(hasil["thumbnail"]))
                    if (parsed_thumbnail.scheme == "https"
                            and parsed_thumbnail.hostname in HOST_GAMBAR_WIKIMEDIA):
                        try:
                            image_bytes, image_type = get_bytes(
                                hasil["thumbnail"], accept="image/*", limit=6 * 1024 * 1024
                            )
                            if (len(image_bytes) <= 6 * 1024 * 1024
                                    and image_type.lower().startswith("image/")):
                                # Pastikan byte benar-benar gambar yang dapat dibaca.
                                # Pillow sudah menjadi dependensi Streamlit; bila validasi
                                # gagal, Overview tetap tampil tanpa elemen gambar.
                                from io import BytesIO
                                from PIL import Image

                                with Image.open(BytesIO(image_bytes)) as image:
                                    image.verify()
                                hasil["thumbnail_data"] = image_bytes
                        except Exception:
                            hasil["thumbnail_data"] = None
                    else:
                        hasil["thumbnail"] = None
    except (HTTPError, URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError):
        pass

    # Page REST with_html menggabungkan metadata revisi dan isi HTML dalam satu request.
    page_html = None
    try:
        raw, _ = get_bytes(
            f"https://id.wikipedia.org/w/rest.php/v1/page/{title_path}/with_html",
            limit=6 * 1024 * 1024,
        )
        if len(raw) <= 6 * 1024 * 1024:
            page = json.loads(raw.decode("utf-8"))
            latest = page.get("latest") or {}
            hasil["last_edited"] = latest.get("timestamp")
            page_html = page.get("html")
            hasil["available"] = True
        else:
            # Artikel sangat besar: metadata revisi tetap diambil melalui endpoint ringan.
            raw_bare, _ = get_bytes(
                f"https://id.wikipedia.org/w/rest.php/v1/page/{title_path}/bare"
            )
            if len(raw_bare) <= 4 * 1024 * 1024:
                page = json.loads(raw_bare.decode("utf-8"))
                hasil["last_edited"] = (page.get("latest") or {}).get("timestamp")
                hasil["available"] = True
    except (HTTPError, URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError):
        pass

    if page_html:
        source = re.sub(r"(?is)<(script|style|noscript)[^>]*>.*?</\1>", " ", page_html)
        plain = html.unescape(re.sub(r"<[^>]+>", " ", source))
        words = re.findall(r"\b[\w]+(?:[-’'][\w]+)*\b", plain, flags=re.UNICODE)
        hasil["word_count"] = len(words) if words else None

    # Edit count endpoint mengembalikan jumlah sampai batas layanan (30.000).
    try:
        raw, _ = get_bytes(
            f"https://id.wikipedia.org/w/rest.php/v1/page/{title_path}/history/counts/edits"
        )
        if len(raw) <= 4 * 1024 * 1024:
            edits = json.loads(raw.decode("utf-8"))
            hasil["edit_count"] = edits.get("count")
            hasil["edit_limit"] = bool(edits.get("limit", False))
    except (HTTPError, URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError):
        pass

    # Kategori artikel dari Action API; kategori pemeliharaan/rintisan tidak diprioritaskan.
    try:
        params = urlencode({
            "action": "query", "prop": "categories", "cllimit": "50",
            "format": "json", "formatversion": "2", "titles": judul_asli,
        })
        raw, _ = get_bytes(f"https://id.wikipedia.org/w/api.php?{params}")
        if len(raw) <= 4 * 1024 * 1024:
            payload = json.loads(raw.decode("utf-8"))
            pages = payload.get("query", {}).get("pages", [])
            if pages:
                nama_kategori = []
                for item in pages[0].get("categories", []):
                    nama = str(item.get("title", "")).split(":", 1)[-1].replace("_", " ").strip()
                    rendah = nama.casefold()
                    # Lewati kategori teknis/pemeliharaan (mis. "Artikel dengan pranala luar
                    # nonaktif", "1000 artikel penting Wikipedia"); yang dipakai kategori isi.
                    # Juga lewati label teknis berbahasa Inggris (mis. "Australian place articles
                    # with no population year") dan kategori yang sama dengan judul artikelnya.
                    if (not nama or rendah == judul_asli.casefold()
                            or rendah.startswith(("artikel", "halaman", "templat", "pages"))
                            or re.search(r"\b(articles?|pages?|templates?|with no|using|use (dmy|mdy))\b", rendah)
                            or any(k in rendah for k in (
                                "rintisan", "semua artikel", "pemeliharaan", "wikipedia", "wikidata",
                                "pranala", "cs1", "galat", "koordinat", "parameter", "artikel penting",
                            ))):
                        continue
                    nama_kategori.append(nama)
                hasil["categories"] = list(dict.fromkeys(nama_kategori))[:3]
    except (HTTPError, URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError):
        pass

    return hasil


def _sumber_gambar(data: dict):
    """Gambar yang sudah divalidasi server sebagai data URI; cadangannya URL resmi Wikimedia."""
    import base64
    isi = data.get("thumbnail_data")
    if isi:
        if isi[:8] == b"\x89PNG\r\n\x1a\n":
            mime = "image/png"
        elif isi[:4] == b"RIFF" and isi[8:12] == b"WEBP":
            mime = "image/webp"
        elif isi[:3] == b"GIF":
            mime = "image/gif"
        else:
            mime = "image/jpeg"
        return f"data:{mime};base64," + base64.b64encode(isi).decode("ascii")
    return html.escape(str(data["thumbnail"]), quote=True) if data.get("thumbnail") else None


def html_overview_artikel_wikipedia(data: dict) -> str:
    """Overview Wikipedia sebagai satu blok HTML: [gambar | judul, kategori, ringkasan] lalu baris info.

    Satu blok HTML (bukan beberapa elemen Streamlit) supaya tinggi dan jaraknya bisa
    disejajarkan dengan kartu kuning di sebelahnya.
    """
    title = html.escape(str(data.get("title") or "Artikel Wikipedia"))
    page_url = html.escape(str(data.get("page_url") or "https://id.wikipedia.org"), quote=True)
    description = html.escape(str(data.get("description") or ""))
    extract = html.escape(" ".join(str(data.get("extract") or "").split()))
    categories = data.get("categories") or []
    chip = "".join(f"<span>{html.escape(str(k))}</span>" for k in categories[:3])

    edit_count = data.get("edit_count")
    edits_text = "-" if edit_count is None else angka(edit_count) + ("+" if data.get("edit_limit") else " kali")
    word_count = data.get("word_count")
    words_text = f"± {angka(word_count)} kata" if word_count else "-"
    last_text = "-"
    if data.get("last_edited"):
        try:
            waktu = pd.Timestamp(data["last_edited"])
            waktu = waktu.tz_localize("UTC") if waktu.tzinfo is None else waktu
            w = waktu.tz_convert("Asia/Jakarta")
            last_text = f"{w.day} {BULAN[w.month - 1][:3]} {w.year}"
        except (TypeError, ValueError):
            pass
    meta = "".join(
        f"<div class='wpo-meta-item'><div class='label'>{label}</div><div class='value'>{html.escape(nilai)}</div></div>"
        for label, nilai in (("Panjang artikel", words_text), ("Jumlah penyuntingan", edits_text),
                             ("Terakhir disunting", last_text))
    )

    gambar = _sumber_gambar(data)
    kolom_gambar = (f"<a class='wpo-gambar' href='{page_url}' target='_blank' rel='noopener noreferrer'>"
                    f"<img src='{gambar}' alt='Gambar artikel {title}' loading='lazy'></a>") if gambar else ""
    teks = (
        f"<div class='wpo-teks'>"
        f"<div class='wpo-judul'><a href='{page_url}' target='_blank' rel='noopener noreferrer'>{title}</a></div>"
        + (f"<div class='wpo-deskripsi'>{description}</div>" if description else "")
        + (f"<div class='wpo-kategori'>{chip}</div>" if chip else "")
        + (f"<div class='wpo-ringkas'>{extract}</div>" if extract
           else "<div class='wpo-ringkas redup'>Ringkasan belum tersedia dari Wikipedia untuk artikel ini.</div>")
        + f"<a class='wpo-link' href='{page_url}' target='_blank' rel='noopener noreferrer'>Baca artikel lengkap di Wikipedia ↗</a>"
        + "</div>"
    )
    kelas_atas = "wpo-atas" if gambar else "wpo-atas tanpa-gambar"
    return (f"<div class='wpo'><div class='{kelas_atas}'>{kolom_gambar}{teks}</div>"
            f"<div class='wpo-meta'>{meta}</div></div>")


def halaman_overview(akhir):
    """Ringkasan kondisi perhatian terkini dan insight berbasis data."""
    akhir_wib = pd.Timestamp(akhir) + timedelta(hours=7)
    seri = query("""SELECT jam_utc, jam_wib, topik, views
                   FROM mart_topik_hourly
                   WHERE jam_utc > %s - INTERVAL '48 hours' AND jam_utc <= %s
                   ORDER BY jam_utc""", (akhir, akhir))
    if seri.empty:
        st.info("Belum ada data pantauan per jam yang dapat ditampilkan.")
        return

    artikel = query("""SELECT judul, topik, views FROM fact_artikel_hourly
                      WHERE jam_utc = %s ORDER BY views DESC""", (akhir,))
    if not artikel.empty:
        artikel = artikel[~artikel["judul"].apply(disembunyikan)].reset_index(drop=True)
    lonjak = query("""SELECT topik, views, baseline, z_score, rasio, status
                     FROM mart_lonjakan_hourly WHERE jam_utc = %s""", (akhir,))
    if not lonjak.empty:
        lonjak = lonjak.set_index("topik")

    terbaru = seri[seri["jam_utc"] == akhir].set_index("topik")["views"]
    semua = seri[seri["topik"] == "semua"].sort_values("jam_utc")
    v_now = float(semua["views"].iloc[-1]) if len(semua) else None
    v_prev = float(semua["views"].iloc[-2]) if len(semua) > 1 else None
    delta_total = (v_now / v_prev - 1) * 100 if v_prev else None
    n_heboh = int((lonjak["status"] == "melonjak").sum()) if len(lonjak) else 0
    n_ramai = int((lonjak["status"] == "naik").sum()) if len(lonjak) else 0
    jumlah_topik = len(TOPIK)
    bertopik = sum(float(terbaru.get(k, 0) or 0) for k in TOPIK)
    total = float(terbaru.get("semua", 0) or 0)
    porsi = bertopik / total * 100 if total else 0

    log = query("SELECT baris_total, baris_idwiki FROM etl_log ORDER BY jam_utc DESC LIMIT 1") if tabel_ada("etl_log") else pd.DataFrame()
    baris_total = log["baris_total"].iloc[0] if len(log) else None
    n_baris, s_baris = angka_ringkas(baris_total)

    judul_halaman(
        "Ringkasan",
        f"Gambaran perhatian terhadap Wikipedia bahasa Indonesia pada {tanggal_id(akhir_wib, jam=True)}.",
    )
    tampil_html(
        "<div class='grid-metrik'>"
        + kartu_metrik("Kunjungan jam terakhir", angka(v_now), "",
                       chip_delta(delta_total, " dibanding jam sebelumnya"))
        + kartu_metrik("Topik Ramai atau Heboh", f"{n_ramai + n_heboh}", f"dari {jumlah_topik} topik",
                       f"{badge('melonjak')} {n_heboh} &nbsp; {badge('naik')} {n_ramai}")
        + kartu_metrik("Porsi pageviews bertopik", angka(porsi, 1), "%",
                       f"{angka(bertopik)} dari {angka(total)} pageviews")
        + kartu_metrik("Baris sumber terakhir", n_baris, s_baris,
                       f"{angka(log['baris_idwiki'].iloc[0]) if len(log) else '-'} baris Wikipedia Indonesia")
        + "</div>"
    )

    # Insight deterministik, dapat ditelusuri kembali ke angka sumber.
    insight = []
    if delta_total is not None:
        arah = "meningkat" if delta_total > 0.5 else ("menurun" if delta_total < -0.5 else "relatif stabil")
        insight.append(
            f"Total pageviews {arah} {angka(abs(delta_total), 1)}% dibandingkan jam sebelumnya."
            if abs(delta_total) > 0.5 else "Total pageviews relatif stabil dibandingkan jam sebelumnya."
        )
    if len(lonjak):
        aktif = lonjak[lonjak["status"].isin(["melonjak", "naik"])].copy()
        if len(aktif):
            aktif["prioritas"] = aktif["status"].map({"melonjak": 2, "naik": 1})
            unggul = aktif.sort_values(["prioritas", "rasio"], ascending=False).iloc[0]
            insight.append(
                f"Topik {nama_topik(unggul.name)} sedang berstatus {'Heboh' if unggul['status'] == 'melonjak' else 'Ramai'}; "
                f"pageviews tercatat {angka(unggul['rasio'], 1)} kali baseline."
                if pd.notna(unggul["rasio"]) else
                f"Topik {nama_topik(unggul.name)} sedang berstatus {'Heboh' if unggul['status'] == 'melonjak' else 'Ramai'}."
            )
        else:
            insight.append("Belum ada topik yang berstatus Ramai atau Heboh pada jam terakhir.")
    if len(artikel):
        teratas = artikel.iloc[0]
        insight.append(
            f"Artikel dengan pageviews tertinggi pada jam terakhir adalah {html.escape(str(teratas['judul']).replace('_', ' '))} "
            f"({angka(teratas['views'])} pageviews)."
        )

    kiri, kanan = st.columns([5, 7])
    with kiri, kartu("insight-overview"):
        tampil_html(judul_kartu("Insight otomatis", "Ringkasan berbasis perubahan metrik aktual, bukan teks generatif."))
        if insight:
            tampil_html("<ol class='insight'>" + "".join(
                f"<li><span class='no'>{i}</span><span>{kalimat}</span></li>" for i, kalimat in enumerate(insight, 1)
            ) + "</ol>")
        else:
            st.caption("Insight akan muncul setelah data per jam tersedia.")
        tampil_html("<div class='kartu-catatan insight-kaki'>Insight diperbarui mengikuti jam data terakhir "
                    "yang berhasil diproses.</div>")

    with kanan, kartu("overview-trend"):
        tampil_html(judul_kartu("Pergerakan total pageviews", "48 jam terakhir · WIB"))
        gabungan = seri[seri["topik"] == "semua"]
        fig = go.Figure()
        if len(gabungan):
            fig.add_trace(go.Scatter(
                x=gabungan["jam_wib"], y=gabungan["views"], name="Seluruh Wikipedia Indonesia",
                mode="lines", line=dict(color=NAVY, width=2.4),
            ))
        st.plotly_chart(gaya_grafik(fig, 280, format_x="%H.%M<br>%d/%m"),
                        use_container_width=True, config=GRAFIK_POLOS)

    # --- Artikel terpopuler + overview Wikipedia dalam satu kartu terpadu ------
    with kartu("overview-featured-article"):
        tampil_html(judul_kartu(
            "Artikel Paling Banyak Dibaca & Overview",
            "Artikel dengan pageviews tertinggi pada snapshot jam terakhir, beserta informasi dari Wikipedia.",
            kanan=f"pukul {akhir_wib:%H.00} WIB",
        ))
        if artikel.empty:
            st.info("Belum ada snapshot artikel pada jam terakhir.")
        else:
            top = artikel.iloc[0]
            topik_utama = top["topik"]
            status_utama = lonjak.loc[topik_utama] if not lonjak.empty and topik_utama in lonjak.index else None
            rasio_utama = angka(status_utama["rasio"], 1) + "x" if status_utama is not None and pd.notna(status_utama["rasio"]) else "-"
            jejak_utama = query("""SELECT views FROM fact_artikel_hourly WHERE judul = %s
                                  AND jam_utc > %s - INTERVAL '48 hours' AND jam_utc <= %s ORDER BY jam_utc""",
                                (top["judul"], akhir, akhir))
            susulan = "".join(
                f"<a href='{link_wiki(j)}' target='_blank' rel='noopener noreferrer'>{i + 2}. {judul_rapi(j)}</a>"
                for i, j in enumerate(artikel["judul"].iloc[1:4])
            )
            overview_wiki = ambil_overview_wikipedia(str(top["judul"]))
            tampil_html(f"""
                <div class="fitur-grid">
                <div class="sorotan">
                  <div class="label"><span class="titik-hidup"></span>Pageviews tertinggi pada jam terakhir</div>
                  <div class="judul"><a href="{link_wiki(top['judul'])}" target="_blank" rel="noopener noreferrer">{judul_rapi(top['judul'])}</a></div>
                  <div class="fakta">
                    <div><span>Pageviews</span><b>{angka(top['views'])}</b></div>
                    <div><span>Topik</span><b>{nama_topik(topik_utama) if topik_utama in TOPIK else 'Lainnya'}</b></div>
                    <div><span>Topik vs biasanya</span><b>{rasio_utama}</b></div>
                  </div>
                  {garis_mini(jejak_utama['views'].tolist(), TINTA, tinggi=40, isi=False) if len(jejak_utama) >= 2 else ''}
                  <div class="menyusul"><span>Menyusul &nbsp;</span>{susulan}</div>
                </div>
                {html_overview_artikel_wikipedia(overview_wiki)}
                </div>""")

    # --- Dua tabel dipertahankan di bawah kartu terpadu ------------------------
    tabel_kiri, tabel_kanan = st.columns([5, 7], gap="large")
    with tabel_kiri, kartu("overview-top-articles-table"):
        tampil_html(judul_kartu("10 Artikel Teratas", kanan=f"pukul {akhir_wib:%H.00} WIB"))
        if artikel.empty:
            st.info("Belum ada snapshot artikel pada jam terakhir.")
        else:
            rows = "".join(
                f"<tr><td class='no'>{i + 1}</td><td class='judul'><a href='{link_wiki(r['judul'])}' target='_blank' rel='noopener noreferrer'>{judul_rapi(r['judul'])}</a></td>"
                f"<td class='angka'>{angka(r['views'])}</td></tr>"
                for i, (_, r) in enumerate(artikel.head(10).iterrows())
            )
            tampil_html(
                "<div class='gulir'><table class='tabel'><thead><tr><th>#</th><th>Artikel</th><th class='kanan'>Pageviews</th></tr></thead>"
                f"<tbody>{rows}</tbody></table></div>"
            )
    with tabel_kanan, kartu("overview-topic-status"):
        tampil_html(judul_kartu("Kondisi setiap topik", "Status berdasarkan perbandingan pageviews dengan baseline historis."))
        rows = []
        for kode in TOPIK:
            if lonjak.empty or kode not in lonjak.index:
                continue
            r = lonjak.loc[kode]
            jejak_topik = seri[seri["topik"] == kode].sort_values("jam_utc")["views"].tolist()
            warna_jejak = AMBER if r["status"] == "melonjak" else NAVY
            rows.append(
                f"<tr><td><span class='topik'><i style='background:{warna_topik(kode)}'></i>"
                f"<b style='color:{TINTA};font-weight:600'>{nama_topik(kode)}</b></span></td>"
                f"<td>{badge(r['status'])}</td><td class='angka'>{angka(r['views'])}</td>"
                f"<td class='angka'>{angka(r['rasio'], 1) + 'x' if pd.notna(r['rasio']) else '-'}</td>"
                f"<td>{garis_mini(jejak_topik, warna_jejak)}</td></tr>"
            )
        if rows:
            tampil_html("<div class='gulir'><table class='tabel'><thead><tr><th>Topik</th><th>Status</th><th class='kanan'>Views</th><th class='kanan'>Vs baseline</th><th>Tren 48 jam</th></tr></thead>"
                        f"<tbody>{''.join(rows)}</tbody></table></div>")
        else:
            st.info("Status topik belum tersedia.")


def halaman_topic_analytics(akhir):
    """Analisis perbandingan, tren panjang, distribusi dan pola musiman topik."""
    judul_halaman("Topik & Lonjakan", "Membandingkan perhatian antar-topik dari aktivitas per jam hingga histori harian sejak 2020.")
    if not tabel_ada("fact_topik_daily"):
        st.info("Histori harian belum tersedia. Jalankan DAG histori dan forecasting terlebih dahulu.")
        return

    rentang = st.segmented_control(
        "Rentang histori", ["3 bulan", "1 tahun", "3 tahun", "Sejak 2020"],
        default="1 tahun", key="topic_long_range",
    ) or "1 tahun"
    jumlah_hari = {"3 bulan": 90, "1 tahun": 365, "3 tahun": 1095, "Sejak 2020": 4000}[rentang]
    harian = query("""SELECT tanggal, topik, views FROM fact_topik_daily
                      WHERE tanggal > (SELECT MAX(tanggal) FROM fact_topik_daily) - (%s * INTERVAL '1 day')
                      ORDER BY tanggal""", (jumlah_hari,))
    if harian.empty:
        st.info("Tidak ada histori topik pada rentang yang dipilih.")
        return

    tersedia = [k for k in ["semua"] + list(TOPIK) if k in set(harian["topik"])]
    if not tersedia:
        st.info("Belum ada kode topik yang dikenali pada histori harian.")
        return
    default = [k for k in ["bencana", "politik", "ekonomi"] if k in tersedia]
    if not default:
        default = tersedia[: min(3, len(tersedia))]
    dipilih = st.pills("Topik untuk dibandingkan", tersedia, selection_mode="multi", default=default,
                       format_func=lambda k: "Seluruh Wikipedia" if k == "semua" else nama_topik(k),
                       label_visibility="collapsed", key="topic_long_selection") or default

    with kartu("topic-long-trend"):
        tampil_html(judul_kartu("Tren perhatian jangka panjang", kanan=rentang))
        d = harian[harian["topik"].isin(dipilih)]
        fig = go.Figure()
        for kode in dipilih:
            z = d[d["topik"] == kode].sort_values("tanggal")
            fig.add_trace(go.Scatter(
                x=z["tanggal"], y=z["views"], name="Seluruh Wikipedia" if kode == "semua" else nama_topik(kode),
                mode="lines", line=dict(color=NAVY if kode == "semua" else warna_topik(kode), width=2),
            ))
        st.plotly_chart(gaya_grafik(fig, 350, format_x="%b<br>%Y" if jumlah_hari > 365 else "%d/%m"),
                        use_container_width=True, config=GRAFIK_POLOS)
        awal = pd.to_datetime(harian["tanggal"]).min()
        terakhir = pd.to_datetime(harian["tanggal"]).max()
        st.caption(f"Cakupan data terpilih: {tanggal_id(awal)} sampai {tanggal_id(terakhir)}. Nilai adalah total pageviews harian per topik.")

    # Perubahan rerata tujuh hari terakhir dibanding tujuh hari sebelumnya.
    perubahan = query("""WITH batas AS (SELECT MAX(tanggal) AS akhir FROM fact_topik_daily),
        ringkas AS (
          SELECT f.topik,
            AVG(f.views) FILTER (WHERE f.tanggal > b.akhir - 7) AS rata_terbaru,
            AVG(f.views) FILTER (WHERE f.tanggal > b.akhir - 14 AND f.tanggal <= b.akhir - 7) AS rata_sebelumnya
          FROM fact_topik_daily f CROSS JOIN batas b
          WHERE f.tanggal > b.akhir - 14 GROUP BY f.topik
        )
        SELECT topik, rata_terbaru, rata_sebelumnya,
          (rata_terbaru / NULLIF(rata_sebelumnya, 0) - 1) * 100 AS perubahan_persen
        FROM ringkas WHERE topik <> 'SEMUA_TOPIK' ORDER BY perubahan_persen DESC NULLS LAST""")
    with kartu("topic-growth-ranking"):
        tampil_html(judul_kartu("Topik dengan perubahan perhatian terbesar", "Perbandingan rata-rata pageviews 7 hari terakhir terhadap 7 hari sebelumnya."))
        if not perubahan.empty:
            rows = "".join(
                f"<tr><td><span class='topik'><i style='background:{warna_topik(r['topik'])}'></i>{nama_topik(r['topik'])}</span></td>"
                f"<td class='angka'>{angka(r['rata_sebelumnya'])}</td><td class='angka'>{angka(r['rata_terbaru'])}</td>"
                f"<td class='angka'>{chip_delta(r['perubahan_persen']) or '-'}</td></tr>"
                for _, r in perubahan.iterrows() if r["topik"] in TOPIK
            )
            tampil_html("<div class='gulir'><table class='tabel'><thead><tr><th>Topik</th><th class='kanan'>Rata-rata sebelumnya</th>"
                        "<th class='kanan'>Rata-rata terbaru</th><th class='kanan'>Perubahan</th></tr></thead>"
                        f"<tbody>{rows}</tbody></table></div>")

    # Pola musiman sederhana: rata-rata historis dikelompokkan menurut bulan dan hari.
    musiman_topik = st.selectbox(
        "Topik untuk analisis pola waktu", [k for k in tersedia if k != "semua"] or tersedia,
        format_func=nama_topik if tersedia and tersedia[0] != "semua" else lambda x: "Seluruh Wikipedia" if x == "semua" else nama_topik(x),
        key="topic_seasonality_selection",
    )
    musiman = harian[harian["topik"] == musiman_topik].copy()
    if len(musiman):
        musiman["tanggal"] = pd.to_datetime(musiman["tanggal"])
        musiman["bulan"] = musiman["tanggal"].dt.month
        musiman["hari"] = musiman["tanggal"].dt.dayofweek
        rata_total = float(musiman["views"].mean()) or 1
        bulanan = musiman.groupby("bulan", as_index=False)["views"].mean()
        bulanan["indeks"] = bulanan["views"] / rata_total * 100
        mingguan = musiman.groupby("hari", as_index=False)["views"].mean()
        mingguan["indeks"] = mingguan["views"] / rata_total * 100
        kiri, kanan = st.columns(2)
        with kiri, kartu("topic-monthly-seasonality"):
            tampil_html(judul_kartu("Pola berdasarkan bulan", "100 = rata-rata harian keseluruhan pada rentang yang dipilih."))
            fig = go.Figure(go.Bar(x=[BULAN[int(x)-1] for x in bulanan["bulan"]], y=bulanan["indeks"],
                                   marker_color=AMBER, name="Indeks bulanan"))
            st.plotly_chart(gaya_grafik(fig, 260, format_x="%b"), use_container_width=True, config=GRAFIK_POLOS)
        with kanan, kartu("topic-weekday-seasonality"):
            tampil_html(judul_kartu("Pola berdasarkan hari", "Perbandingan rata-rata berdasarkan hari dalam minggu."))
            fig = go.Figure(go.Bar(x=[HARI[int(x)] for x in mingguan["hari"]], y=mingguan["indeks"],
                                   marker_color=BIRU, name="Indeks mingguan"))
            st.plotly_chart(gaya_grafik(fig, 260, format_x="%a"), use_container_width=True, config=GRAFIK_POLOS)

    # Pertahankan analisis hourly yang sudah ada: trend 48 jam, heatmap dan share.
    seri = (query("""SELECT jam_utc, jam_wib, topik, views FROM mart_topik_hourly
                     WHERE jam_utc > %s - INTERVAL '48 hours' AND jam_utc <= %s ORDER BY jam_utc""", (akhir, akhir))
            if akhir is not None and tabel_ada("mart_topik_hourly") else pd.DataFrame())
    if not seri.empty:
        kiri, kanan = st.columns([7, 5])
        with kiri, kartu("topic-hourly-comparison"):
            tampil_html(judul_kartu("Perbandingan aktivitas 48 jam", "Perubahan perhatian per jam untuk topik terpilih."))
            ada = [k for k in TOPIK if k in set(seri["topik"])]
            awal = [k for k in ada if k in dipilih][:3] or ada[:3]
            pilih_jam = st.pills("Topik", ada, selection_mode="multi", default=awal,
                                 format_func=nama_topik, label_visibility="collapsed", key="topic_hourly_selection") or awal
            fig = go.Figure()
            for kode in pilih_jam:
                z = seri[seri["topik"] == kode]
                fig.add_trace(go.Scatter(x=z["jam_wib"], y=z["views"], name=nama_topik(kode),
                                         mode="lines", line=dict(color=warna_topik(kode), width=2)))
            st.plotly_chart(gaya_grafik(fig, 300, format_x="%H.%M<br>%d/%m"), use_container_width=True, config=GRAFIK_POLOS)
        with kanan, kartu("topic-hourly-share"):
            tampil_html(judul_kartu("Pembagian pageviews bertopik", "Proporsi pageviews dari delapan topik pada jam terakhir."))
            latest = seri[seri["jam_utc"] == akhir].set_index("topik")["views"]
            aktif = sorted([k for k in TOPIK if float(latest.get(k, 0) or 0) > 0],
                           key=lambda k: -float(latest.get(k, 0) or 0))
            total_topik = sum(float(latest.get(k, 0) or 0) for k in aktif) or 1
            segmen = "".join(
                f"<div style='flex:{float(latest[k]):.0f}; background:{warna_topik(k)}' title='{nama_topik(k)}: {angka(latest[k])}'></div>"
                for k in aktif
            )
            batang = "".join(
                f"<div class='batang'><span>{nama_topik(k)}</span><div class='jalur'><div class='isi' "
                f"style='width:{float(latest[k]) / total_topik * 100:.1f}%; background:{warna_topik(k)}'></div></div>"
                f"<span class='nilai'>{float(latest[k]) / total_topik * 100:.1f}%</span></div>"
                for k in aktif
            )
            if aktif:
                tampil_html(f"<div class='porsi'>{segmen}</div><div style='margin-top:12px'>{batang}</div>")
            else:
                st.info("Belum ada pageviews yang tercatat pada topik terpilih.")


    if len(seri):
        with kartu("topic-hourly-heatmap"):
            tampil_html(judul_kartu("Peta panas aktivitas per jam", "Warna menunjukkan pageviews relatif terhadap rata-rata masing-masing topik dalam jendela 48 jam."))
            heat = seri[seri["topik"].isin(TOPIK)].copy()
            if len(heat):
                rerata_topik = heat.groupby("topik")["views"].transform("mean")
                heat["indeks"] = heat["views"] / rerata_topik.where(rerata_topik.ne(0))
                urut = [k for k in reversed(list(TOPIK)) if k in set(heat["topik"])]
                pv = heat.pivot_table(index="topik", columns="jam_wib", values="indeks").reindex(urut)
                asli = heat.pivot_table(index="topik", columns="jam_wib", values="views").reindex(urut)
                fig = go.Figure(go.Heatmap(
                    z=pv.values, x=pv.columns, y=[nama_topik(k) for k in pv.index], customdata=asli.values,
                    colorscale=[[0, "#F4F5F5"], [0.4, "#F6EDB0"], [0.7, MUSTARD], [1, AMBER]],
                    zmin=0.5, zmax=2.0, xgap=3, ygap=3, showscale=False,
                    hovertemplate="%{y}<br>%{x|%d/%m %H.%M} WIB<br>%{customdata:,.0f} pageviews<br>%{z:.1f}x rata-ratanya<extra></extra>",
                ))
                fig.update_layout(height=330, margin=dict(l=0, r=4, t=8, b=0),
                                  font=dict(family="Inter, sans-serif", color=REDUP, size=12),
                                  paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", hovermode="closest")
                fig.update_xaxes(showgrid=False, linecolor=GARIS, ticks="")
                fig.update_yaxes(gridcolor="rgba(0,0,0,0)", ticks="", tickfont=dict(color=TINTA))
                st.plotly_chart(fig, use_container_width=True, config=GRAFIK_POLOS)
            else:
                st.info("Belum ada catatan topik untuk membentuk peta panas.")


def _query_article_period_comparison(akhir):
    """Perbandingan rerata snapshots artikel untuk dua jendela 24 jam."""
    return query("""WITH batas AS (SELECT %s::timestamp AS akhir),
        ringkas AS (
          SELECT f.judul, f.topik,
            AVG(f.views) FILTER (WHERE f.jam_utc > b.akhir - INTERVAL '24 hours') AS rerata_sekarang,
            COUNT(*) FILTER (WHERE f.jam_utc > b.akhir - INTERVAL '24 hours') AS catatan_sekarang,
            AVG(f.views) FILTER (WHERE f.jam_utc > b.akhir - INTERVAL '48 hours'
                                  AND f.jam_utc <= b.akhir - INTERVAL '24 hours') AS rerata_sebelumnya,
            COUNT(*) FILTER (WHERE f.jam_utc > b.akhir - INTERVAL '48 hours'
                                  AND f.jam_utc <= b.akhir - INTERVAL '24 hours') AS catatan_sebelumnya
          FROM fact_artikel_hourly f CROSS JOIN batas b
          WHERE f.jam_utc > b.akhir - INTERVAL '48 hours' AND f.jam_utc <= b.akhir
          GROUP BY f.judul, f.topik
        )
        SELECT judul, topik, rerata_sekarang, rerata_sebelumnya, catatan_sekarang, catatan_sebelumnya,
          rerata_sekarang - rerata_sebelumnya AS perubahan_views,
          (rerata_sekarang / NULLIF(rerata_sebelumnya, 0) - 1) * 100 AS perubahan_persen
        FROM ringkas
        WHERE catatan_sekarang >= 6 AND catatan_sebelumnya >= 6 AND rerata_sebelumnya > 0
          AND judul NOT ILIKE '%%porn%%'
        ORDER BY perubahan_persen DESC NULLS LAST""", (akhir,))


def halaman_article_explorer(akhir):
    """Pencarian, ranking perubahan, kontribusi dan histori artikel."""
    judul_halaman("Eksplorasi Artikel", "Menelusuri artikel yang populer, sedang naik atau turun, dan kontribusinya terhadap perubahan perhatian topik.")
    artikel_terbaru = query("""SELECT judul, topik, views FROM fact_artikel_hourly
                              WHERE jam_utc = %s ORDER BY views DESC""", (akhir,))
    if not artikel_terbaru.empty:
        artikel_terbaru = artikel_terbaru[~artikel_terbaru["judul"].apply(disembunyikan)].reset_index(drop=True)

    pencarian = st.text_input("Cari judul artikel", placeholder="Ketik sebagian judul artikel…", key="article_search_input")
    if pencarian.strip():
        hasil_cari = query("""SELECT judul, topik, MAX(views) AS puncak_views, COUNT(*) AS jumlah_catatan
                             FROM fact_artikel_hourly
                             WHERE jam_utc > %s - INTERVAL '72 hours' AND jam_utc <= %s
                               AND judul ILIKE %s
                             GROUP BY judul, topik ORDER BY puncak_views DESC LIMIT 100""",
                           (akhir, akhir, f"%{pencarian.strip()}%"))
        if not hasil_cari.empty:
            hasil_cari = hasil_cari[~hasil_cari["judul"].apply(disembunyikan)].reset_index(drop=True)
        st.caption("Hasil pencarian dibatasi pada artikel yang tercatat dalam snapshot terpantau selama 72 jam terakhir.")
        if hasil_cari.empty:
            st.info("Tidak ditemukan artikel yang cocok pada data terpantau 72 jam terakhir.")
        else:
            rows = "".join(
                f"<tr><td><a href='{link_wiki(r['judul'])}' target='_blank'>{judul_rapi(r['judul'])}</a></td>"
                f"<td>{nama_topik(r['topik']) if r['topik'] in TOPIK else 'Lainnya'}</td>"
                f"<td class='angka'>{angka(r['puncak_views'])}</td><td class='angka'>{angka(r['jumlah_catatan'])}</td></tr>"
                for _, r in hasil_cari.head(20).iterrows()
            )
            tampil_html("<div class='kartu'><div class='kartu-judul'><h3>Hasil pencarian</h3></div>"
                        "<div class='gulir'><table class='tabel'><thead><tr><th>Artikel</th><th>Topik</th><th class='kanan'>Pageviews tertinggi</th><th class='kanan'>Catatan</th></tr></thead>"
                        f"<tbody>{rows}</tbody></table></div></div>")
        judul_pilihan = hasil_cari["judul"].tolist() if not hasil_cari.empty else []
    else:
        judul_pilihan = artikel_terbaru["judul"].head(100).tolist() if not artikel_terbaru.empty else []

    if not artikel_terbaru.empty:
        with kartu("article-current-top10"):
            tampil_html(judul_kartu("10 artikel teratas", "Peringkat pada snapshot jam terakhir."))
            rows = "".join(
                f"<tr><td class='no'>{i + 1}</td><td><a href='{link_wiki(r['judul'])}' target='_blank'>{judul_rapi(r['judul'])}</a></td>"
                f"<td>{nama_topik(r['topik']) if r['topik'] in TOPIK else 'Lainnya'}</td><td class='angka'>{angka(r['views'])}</td></tr>"
                for i, (_, r) in enumerate(artikel_terbaru.head(10).iterrows())
            )
            tampil_html("<table class='tabel'><thead><tr><th>#</th><th>Artikel</th><th>Topik</th><th class='kanan'>Pageviews</th></tr></thead>"
                        f"<tbody>{rows}</tbody></table>")

    perubahan = _query_article_period_comparison(akhir)
    if not perubahan.empty:
        perubahan = perubahan[~perubahan["judul"].apply(disembunyikan)].reset_index(drop=True)
    naik = perubahan.sort_values("perubahan_persen", ascending=False).head(10) if not perubahan.empty else perubahan
    turun = perubahan.sort_values("perubahan_persen", ascending=True).head(10) if not perubahan.empty else perubahan
    kiri, kanan = st.columns(2)
    for wadah, data, judul, key in [
        (kiri, naik, "Artikel yang sedang meningkat", "article-rising"),
        (kanan, turun, "Artikel yang sedang menurun", "article-declining"),
    ]:
        with wadah, kartu(key):
            tampil_html(judul_kartu(judul, "Rata-rata pageviews pada dua periode 24 jam yang dibandingkan."))
            if data.empty:
                st.info("Belum cukup catatan artikel untuk membuat perbandingan yang stabil.")
            else:
                rows = "".join(
                    f"<tr><td class='judul'><a href='{link_wiki(r['judul'])}' target='_blank'>{judul_rapi(r['judul'])}</a></td>"
                    f"<td class='angka'>{angka(r['perubahan_persen'], 1)}%</td>"
                    f"<td class='angka'>{angka(r['rerata_sekarang'])}</td></tr>"
                    for _, r in data.iterrows()
                )
                tampil_html("<table class='tabel'><thead><tr><th>Artikel</th><th class='kanan'>Perubahan</th><th class='kanan'>Rata-rata terbaru</th></tr></thead>"
                            f"<tbody>{rows}</tbody></table>")

    # Kontribusi artikel pada kenaikan pageviews suatu topik (hanya artikel tercatat).
    topik_tersedia = [k for k in TOPIK if not perubahan.empty and k in set(perubahan["topik"])]
    if topik_tersedia:
        topik_kontribusi = st.selectbox("Topik untuk analisis kontribusi", topik_tersedia,
                                        format_func=nama_topik, key="article_contribution_topic")
        kontri = perubahan[perubahan["topik"] == topik_kontribusi].copy()
        kontri["kenaikan"] = pd.to_numeric(kontri["perubahan_views"], errors="coerce").clip(lower=0)
        total_kenaikan = float(kontri["kenaikan"].sum())
        kontri = kontri.sort_values("kenaikan", ascending=False).head(10)
        if total_kenaikan > 0 and len(kontri):
            kontri["kontribusi"] = kontri["kenaikan"] / total_kenaikan * 100
            fig = go.Figure(go.Bar(
                x=kontri["kenaikan"], y=[j.replace("_", " ") for j in kontri["judul"]],
                orientation="h", marker_color=AMBER,
                customdata=kontri["kontribusi"],
                hovertemplate="%{y}<br>Kenaikan rerata: %{x:,.0f}<br>Porsi kenaikan positif: %{customdata:.1f}%<extra></extra>",
            ))
            fig.update_layout(yaxis=dict(autorange="reversed"))
            with kartu("article-contribution"):
                tampil_html(judul_kartu("Artikel yang berkontribusi pada kenaikan topik", f"Topik {nama_topik(topik_kontribusi)} · artikel terpantau."))
                st.plotly_chart(gaya_grafik(fig, 320), use_container_width=True, config=GRAFIK_POLOS)
        else:
            st.info("Tidak ditemukan kenaikan positif yang cukup pada artikel terpantau untuk topik ini.")

    # Gunakan komponen detail yang sudah ada agar histori per jam, perangkat dan CSV tetap tersedia.
    if judul_pilihan:
        st.markdown("#### Detail histori artikel")
        panel_eksplorasi_artikel(artikel_terbaru, akhir, judul_pilihan=judul_pilihan)
    else:
        st.info("Pilih atau cari artikel yang tersedia untuk membuka histori pageviews-nya.")
    st.caption(
        "Catatan cakupan: fact_artikel_hourly berisi artikel bertopik dan artikel teratas yang terpantau, "
        "bukan arsip lengkap seluruh artikel Wikipedia. Ranking perubahan menggunakan rerata snapshot yang tersedia "
        "dan mensyaratkan sedikitnya enam catatan pada masing-masing periode 24 jam. "
        "Artikel bertema dewasa dan judi tidak ditampilkan namanya, tetapi tetap ikut dihitung dalam total."
    )


def halaman_anomaly_center(akhir):
    """Pusat kejadian anomali, kronologi, severity dan artikel terkait."""
    judul_halaman("Pusat Lonjakan", "Menelusuri kapan perhatian menyimpang dari baseline, seberapa besar perubahannya, dan artikel yang tercatat saat kejadian.")
    data = query("""SELECT jam_utc, jam_wib, topik, views, baseline, z_score, rasio, status
                   FROM mart_lonjakan_hourly
                   WHERE jam_utc > %s - INTERVAL '7 days' AND jam_utc <= %s
                   ORDER BY jam_utc""", (akhir, akhir))
    if data.empty:
        st.info("Belum ada histori deteksi lonjakan dalam 7 hari terakhir.")
        return

    terbaru = data[data["jam_utc"] == akhir].copy()
    heboh = int((terbaru["status"] == "melonjak").sum())
    ramai = int((terbaru["status"] == "naik").sum())
    turun = int((terbaru["status"] == "turun").sum())
    normal = int((terbaru["status"] == "normal").sum())
    tampil_html(
        "<div class='grid-metrik'>"
        + kartu_metrik("Heboh", angka(heboh), "topik")
        + kartu_metrik("Ramai", angka(ramai), "topik")
        + kartu_metrik("Tenang", angka(normal), "topik")
        + kartu_metrik("Sepi", angka(turun), "topik")
        + "</div>"
    )

    kiri, kanan = st.columns([5, 7])
    with kiri, kartu("anomaly-current-status"):
        tampil_html(judul_kartu("Status topik terakhir", "Perbandingan terhadap baseline yang digunakan oleh pipeline deteksi."))
        rows = "".join(
            f"<tr><td><span class='topik'><i style='background:{warna_topik(r['topik'])}'></i>{nama_topik(r['topik'])}</span></td>"
            f"<td>{badge(r['status'])}</td><td class='angka'>{angka(r['rasio'], 1) + 'x' if pd.notna(r['rasio']) else '-'}</td>"
            f"<td class='angka'>{angka(r['z_score'], 2)}</td></tr>"
            for _, r in terbaru.sort_values("rasio", ascending=False, na_position="last").iterrows()
        )
        tampil_html("<table class='tabel'><thead><tr><th>Topik</th><th>Status</th><th class='kanan'>Rasio</th><th class='kanan'>Z-score</th></tr></thead>"
                    f"<tbody>{rows}</tbody></table>")
    with kanan, kartu("anomaly-timeline"):
        tampil_html(judul_kartu("Kronologi status anomali", "72 jam terakhir · satu garis untuk setiap topik."))
        pilihan = [k for k in TOPIK if k in set(data["topik"])]
        default = pilihan[:4]
        dipilih = st.pills("Topik", pilihan, selection_mode="multi", default=default,
                           format_func=nama_topik, label_visibility="collapsed", key="anomaly_topics") or default
        z = data[data["topik"].isin(dipilih)]
        fig = go.Figure()
        for kode in dipilih:
            d = z[z["topik"] == kode]
            fig.add_trace(go.Scatter(x=d["jam_wib"], y=d["rasio"], name=nama_topik(kode),
                                     mode="lines", line=dict(color=warna_topik(kode), width=2)))
        fig.add_hline(y=1, line_dash="dot", line_color=SAMAR)
        st.plotly_chart(gaya_grafik(fig, 280, mulai_nol=False, format_x="%H.%M<br>%d/%m"),
                        use_container_width=True, config=GRAFIK_POLOS)

    kejadian = rangkum_riwayat_lonjakan(data)
    with kartu("anomaly-event-ranking"):
        tampil_html(judul_kartu("Daftar kejadian Ramai dan Heboh", "Jam yang berurutan pada topik yang sama digabung menjadi satu kejadian.",
                                kanan=f"{len(kejadian)} kejadian" if not kejadian.empty else "0 kejadian"))
        if kejadian.empty:
            st.info("Belum ada kejadian Ramai atau Heboh dalam jendela 72 jam.")
            return
        ranking = kejadian.sort_values("rasio_puncak", ascending=False, na_position="last")
        rows = "".join(
            f"<tr><td>{nama_topik(r['topik'])}</td><td>{tanggal_id(r['mulai_wib'], jam=True, pendek=True)} – {tanggal_id(r['selesai_wib'], jam=True, pendek=True)}</td>"
            f"<td>{tanggal_id(r['puncak_wib'], jam=True, pendek=True)}</td><td>{badge(r['status_puncak'])}</td>"
            f"<td class='angka'>{angka(r['rasio_puncak'], 1)}x</td><td class='angka'>{angka(r['durasi_jam'])} jam</td></tr>"
            for _, r in ranking.iterrows()
        )
        tampil_html("<div class='gulir'><table class='tabel'><thead><tr><th>Topik</th><th>Periode</th><th>Puncak</th><th>Status</th><th class='kanan'>Rasio puncak</th><th class='kanan'>Durasi</th></tr></thead>"
                    f"<tbody>{rows}</tbody></table></div>")

    ranking = ranking.reset_index(drop=True)
    opsi = list(range(len(ranking)))
    def label_event(indeks):
        r = ranking.iloc[indeks]
        return f"{nama_topik(r['topik'])} · puncak {tanggal_id(r['puncak_wib'], jam=True, pendek=True)} · {angka(r['rasio_puncak'], 1)}x"
    indeks_event = st.selectbox("Pilih kejadian untuk ditelusuri", opsi, format_func=label_event, key="anomaly_event_detail")
    baris_event = ranking.iloc[indeks_event]
    topik_event = baris_event["topik"]
    puncak_utc = pd.Timestamp(baris_event["puncak_wib"]) - pd.Timedelta(hours=7)
    seri_event = query("""SELECT jam_wib, views, baseline, rasio, z_score, status
                         FROM mart_lonjakan_hourly WHERE topik = %s
                           AND jam_utc > %s - INTERVAL '12 hours' AND jam_utc <= %s + INTERVAL '12 hours'
                         ORDER BY jam_utc""", (topik_event, puncak_utc, puncak_utc))
    kiri, kanan = st.columns([7, 5])
    with kiri, kartu("anomaly-event-detail-chart"):
        tampil_html(judul_kartu("Detail perkembangan kejadian", f"Topik {nama_topik(topik_event)} · jendela 24 jam di sekitar puncak."))
        fig = go.Figure()
        if len(seri_event):
            fig.add_trace(go.Scatter(x=seri_event["jam_wib"], y=seri_event["views"], name="Pageviews aktual",
                                     line=dict(color=NAVY, width=2.4)))
            fig.add_trace(go.Scatter(x=seri_event["jam_wib"], y=seri_event["baseline"], name="Baseline",
                                     line=dict(color=AMBER, width=1.8, dash="dot")))
        st.plotly_chart(gaya_grafik(fig, 280, format_x="%H.%M<br>%d/%m"), use_container_width=True, config=GRAFIK_POLOS)
    with kanan, kartu("anomaly-event-metrics"):
        tampil_html(judul_kartu("Ringkasan kejadian"))
        tampil_html(
            "<div class='grid-metrik'>"
            + kartu_metrik("Status puncak", "Heboh" if baris_event["status_puncak"] == "melonjak" else "Ramai")
            + kartu_metrik("Rasio puncak", angka(baris_event["rasio_puncak"], 1), "x")
            + kartu_metrik("Durasi", angka(baris_event["durasi_jam"]), "jam")
            + kartu_metrik("Waktu puncak", tanggal_id(baris_event["puncak_wib"], jam=True, pendek=True))
            + "</div>"
        )

    if len(ranking) > 1:
        with kartu("anomaly-event-comparison"):
            tampil_html(judul_kartu("Bandingkan dua kejadian", "Membandingkan bentuk perubahan rasio terhadap baseline pada dua kejadian terpilih."))
            kolom_a, kolom_b = st.columns(2)
            with kolom_a:
                event_a = st.selectbox("Kejadian A", opsi, format_func=label_event, key="anomaly_compare_a")
            pilihan_b = [i for i in opsi if i != event_a]
            with kolom_b:
                event_b = st.selectbox("Kejadian B", pilihan_b, format_func=label_event, key="anomaly_compare_b")

            fig_banding = go.Figure()
            for indeks, warna in [(event_a, NAVY), (event_b, AMBER)]:
                ev = ranking.iloc[indeks]
                peak_utc = pd.Timestamp(ev["puncak_wib"]) - pd.Timedelta(hours=7)
                riwayat_ev = query("""SELECT jam_utc, rasio FROM mart_lonjakan_hourly
                                     WHERE topik = %s AND jam_utc > %s - INTERVAL '12 hours'
                                       AND jam_utc <= %s + INTERVAL '12 hours' ORDER BY jam_utc""",
                                   (ev["topik"], peak_utc, peak_utc))
                if not riwayat_ev.empty:
                    waktu = pd.to_datetime(riwayat_ev["jam_utc"])
                    riwayat_ev["jam_rel"] = (waktu - peak_utc).dt.total_seconds() / 3600
                    fig_banding.add_trace(go.Scatter(
                        x=riwayat_ev["jam_rel"], y=riwayat_ev["rasio"],
                        name=label_event(indeks), mode="lines+markers",
                        line=dict(color=warna, width=2.2),
                    ))
            fig_banding.add_vline(x=0, line_dash="dot", line_color=SAMAR)
            fig_banding.add_hline(y=1, line_dash="dot", line_color=GARIS)
            fig_banding.update_xaxes(title="Jam relatif terhadap puncak", tickprefix="T")
            st.plotly_chart(gaya_grafik(fig_banding, 300, mulai_nol=False),
                            use_container_width=True, config=GRAFIK_POLOS)
            perbandingan = [ranking.iloc[event_a], ranking.iloc[event_b]]
            rows_banding = "".join(
                f"<tr><td>{nama_topik(r['topik'])}</td><td>{badge(r['status_puncak'])}</td>"
                f"<td class='angka'>{angka(r['rasio_puncak'], 1)}x</td><td class='angka'>{angka(r['durasi_jam'])} jam</td>"
                f"<td>{tanggal_id(r['puncak_wib'], jam=True, pendek=True)}</td></tr>"
                for r in perbandingan
            )
            tampil_html("<table class='tabel'><thead><tr><th>Topik</th><th>Status</th><th class='kanan'>Rasio puncak</th>"
                        "<th class='kanan'>Durasi</th><th>Waktu puncak</th></tr></thead>"
                        f"<tbody>{rows_banding}</tbody></table>")

    # Artikel yang tercatat pada jam puncak dibandingkan satu jam sebelumnya.
    artikel_event = query("""SELECT a.judul, a.views AS views_puncak, b.views AS views_sebelumnya,
                                    a.views - COALESCE(b.views, 0) AS perubahan
                             FROM fact_artikel_hourly a
                             LEFT JOIN fact_artikel_hourly b
                               ON b.judul = a.judul AND b.jam_utc = a.jam_utc - INTERVAL '1 hour'
                             WHERE a.jam_utc = %s AND a.topik = %s
                             ORDER BY perubahan DESC LIMIT 10""", (puncak_utc, topik_event))
    if not artikel_event.empty:
        artikel_event = artikel_event[~artikel_event["judul"].apply(disembunyikan)].reset_index(drop=True)
    with kartu("anomaly-affected-articles"):
        tampil_html(judul_kartu("Artikel terpantau saat puncak", "Perubahan dibanding snapshot satu jam sebelumnya; bukan atribusi sebab-akibat."))
        if artikel_event.empty:
            st.info("Tidak ada artikel topik ini yang tercatat tepat pada jam puncak.")
        else:
            rows = "".join(
                f"<tr><td><a href='{link_wiki(r['judul'])}' target='_blank'>{judul_rapi(r['judul'])}</a></td>"
                f"<td class='angka'>{angka(r['views_sebelumnya'])}</td><td class='angka'>{angka(r['views_puncak'])}</td>"
                f"<td class='angka'>{angka(r['perubahan'])}</td></tr>"
                for _, r in artikel_event.iterrows()
            )
            tampil_html("<table class='tabel'><thead><tr><th>Artikel</th><th class='kanan'>Jam sebelumnya</th><th class='kanan'>Saat puncak</th><th class='kanan'>Selisih</th></tr></thead>"
                        f"<tbody>{rows}</tbody></table>")
    st.caption("Jendela pencarian riwayat kejadian adalah 7 hari; jumlah hasil yang tersedia mengikuti retensi data warehouse. Analisis artikel hanya mencakup artikel yang tercatat dalam fact_artikel_hourly.")


def halaman_data_pipeline(akhir):
    """Kualitas, kelengkapan, cakupan histori dan aktivitas ETL yang tersimpan."""
    judul_halaman("Data & Pipeline", "Memeriksa keterkinian, kelengkapan, cakupan data analitik, serta catatan pemrosesan ETL.")
    if tabel_ada("etl_log") and akhir is not None:
        panel_kesehatan_data(akhir)
    else:
        st.info("Tabel etl_log belum tersedia; pemeriksaan kesehatan data belum dapat dijalankan.")

    if tabel_ada("etl_log"):
        log = query("""SELECT jam_utc + INTERVAL '7 hours' AS jam_wib,
                              baris_total, baris_idwiki, views_idwiki, diproses_pada + INTERVAL '7 hours' AS diproses_wib
                       FROM etl_log ORDER BY jam_utc DESC LIMIT 72""")
        if not log.empty:
            kiri, kanan = st.columns([7, 5])
            with kiri, kartu("etl-volume"):
                tampil_html(judul_kartu("Volume pemrosesan ETL", "Jumlah baris sumber global dan baris Wikipedia Indonesia yang tercatat."))
                d = log.sort_values("jam_wib")
                fig = go.Figure()
                fig.add_trace(go.Bar(x=d["jam_wib"], y=d["baris_total"], name="Semua wiki", marker_color="#C9D6EA"))
                fig.add_trace(go.Bar(x=d["jam_wib"], y=d["baris_idwiki"], name="Wikipedia Indonesia", marker_color=NAVY))
                fig.update_layout(barmode="overlay", bargap=0.25)
                st.plotly_chart(gaya_grafik(fig, 280, format_x="%H.%M<br>%d/%m"), use_container_width=True, config=GRAFIK_POLOS)
            with kanan, kartu("etl-summary"):
                tampil_html(judul_kartu("Ringkasan pemrosesan terbaru"))
                terakhir = log.iloc[0]
                tampil_html(
                    "<div class='grid-metrik'>"
                    + kartu_metrik("Baris global", angka(terakhir["baris_total"]))
                    + kartu_metrik("Baris Wikipedia ID", angka(terakhir["baris_idwiki"]))
                    + kartu_metrik("Pageviews Wikipedia ID", angka(terakhir["views_idwiki"]))
                    + kartu_metrik("Catatan tersedia", angka(len(log)), "jam")
                    + "</div>"
                )
            with kartu("etl-history"):
                tampil_html(judul_kartu("Catatan ETL terbaru", "Log menunjukkan jam data yang tercatat; bukan status task Airflow."))
                rows = "".join(
                    f"<tr><td>{tanggal_id(r['jam_wib'], jam=True, pendek=True)}</td><td class='angka'>{angka(r['baris_total'])}</td>"
                    f"<td class='angka'>{angka(r['baris_idwiki'])}</td><td class='angka'>{angka(r['views_idwiki'])}</td>"
                    f"<td>{tanggal_id(r['diproses_wib'], jam=True, pendek=True) if pd.notna(r['diproses_wib']) else '-'}</td></tr>"
                    for _, r in log.head(24).iterrows()
                )
                tampil_html("<div class='gulir'><table class='tabel'><thead><tr><th>Jam data (WIB)</th><th class='kanan'>Baris global</th>"
                            "<th class='kanan'>Baris ID</th><th class='kanan'>Views ID</th><th>Diproses pada</th></tr></thead>"
                            f"<tbody>{rows}</tbody></table></div>")

    if tabel_ada("fact_topik_daily"):
        histori = query("""SELECT topik, MIN(tanggal) AS mulai, MAX(tanggal) AS akhir,
                                  COUNT(*) AS jumlah_hari, SUM(views) AS total_views
                           FROM fact_topik_daily GROUP BY topik ORDER BY topik""")
        with kartu("daily-data-coverage"):
            tampil_html(judul_kartu("Cakupan histori harian", "Rentang dan jumlah catatan yang tersimpan per topik."))
            if not histori.empty:
                rows = "".join(
                    f"<tr><td>{'Seluruh Wikipedia' if r['topik'] == 'semua' else nama_topik(r['topik'])}</td>"
                    f"<td>{tanggal_id(pd.Timestamp(r['mulai']))}</td><td>{tanggal_id(pd.Timestamp(r['akhir']))}</td>"
                    f"<td class='angka'>{angka(r['jumlah_hari'])}</td><td class='angka'>{angka(r['total_views'])}</td></tr>"
                    for _, r in histori.iterrows()
                )
                tampil_html("<div class='gulir'><table class='tabel'><thead><tr><th>Topik</th><th>Mulai</th><th>Terakhir</th>"
                            "<th class='kanan'>Jumlah hari</th><th class='kanan'>Akumulasi views</th></tr></thead>"
                            f"<tbody>{rows}</tbody></table></div>")

    if tabel_ada("dim_artikel_topik"):
        mapping = query("""SELECT topik, COUNT(*) AS jumlah_artikel,
                                  COUNT(*) FILTER (WHERE kategori_asal IS NOT NULL AND kategori_asal <> '') AS dengan_kategori
                           FROM dim_artikel_topik GROUP BY topik ORDER BY jumlah_artikel DESC""")
        with kartu("topic-mapping-coverage"):
            tampil_html(judul_kartu("Pemetaan artikel ke topik", "Jumlah artikel pada dim_artikel_topik; bukan persentase dari seluruh artikel Wikipedia."))
            if not mapping.empty:
                rows = "".join(
                    f"<tr><td>{nama_topik(r['topik']) if r['topik'] in TOPIK else html.escape(str(r['topik']))}</td>"
                    f"<td class='angka'>{angka(r['jumlah_artikel'])}</td><td class='angka'>{angka(r['dengan_kategori'])}</td></tr>"
                    for _, r in mapping.iterrows()
                )
                tampil_html("<table class='tabel'><thead><tr><th>Topik</th><th class='kanan'>Artikel terpetakan</th>"
                            "<th class='kanan'>Memiliki kategori asal</th></tr></thead>"
                            f"<tbody>{rows}</tbody></table>")
    st.caption(
        "Panel ini membaca tabel warehouse yang tersedia. Status setiap task DAG Airflow, durasi per task, "
        "dan log error scheduler tidak ditampilkan karena saat ini belum disimpan ke tabel dashboard."
    )



# ==============================================================================
# NAVIGASI MULTI-HALAMAN (Streamlit 1.41.1)
# ==============================================================================
def _akhir_aktif():
    """Konteks data yang dihitung sekali sebelum navigasi dijalankan."""
    return st.session_state.get("_wiki_pulse_akhir")


def halaman_ringkasan_navigasi():
    akhir = _akhir_aktif()
    if akhir is None:
        st.info("Belum ada data per jam. Nyalakan DAG wiki_pageviews_hourly di Airflow, lalu tunggu run pertama selesai.")
    else:
        halaman_overview(akhir)


def halaman_topik_lonjakan_navigasi():
    akhir = _akhir_aktif()
    if akhir is None:
        st.info("Belum ada data per jam untuk analisis topik dan lonjakan.")
        return
    # Kedua modul saling melengkapi: bagian pertama membaca tren/pola kategori,
    # bagian kedua menelusuri episode anomali dari mart_lonjakan_hourly.
    halaman_topic_analytics(akhir)
    st.markdown("<div style='height:8px'></div>", unsafe_allow_html=True)
    if tabel_ada("mart_lonjakan_hourly"):
        halaman_anomaly_center(akhir)
    else:
        st.info("Data deteksi lonjakan belum tersedia. Jalankan DAG wiki_pageviews_hourly terlebih dahulu.")


def halaman_eksplorasi_artikel_navigasi():
    akhir = _akhir_aktif()
    if akhir is None or not tabel_ada("fact_artikel_hourly"):
        st.info("Data artikel per jam belum tersedia. Jalankan DAG wiki_pageviews_hourly terlebih dahulu.")
    else:
        halaman_article_explorer(akhir)


def halaman_forecasting_navigasi():
    evaluasi = query("""SELECT topik, model, mape, mae, rmse, n_hari, terbaik, dibuat_pada
                       FROM mart_evaluasi_model""") if tabel_ada("mart_evaluasi_model") else pd.DataFrame()
    if evaluasi.empty:
        st.info("Hasil model belum ada. Jalankan DAG wiki_histori_forecast di Airflow, lalu tunggu sampai selesai.")
    else:
        halaman_perkiraan(evaluasi)


def halaman_data_pipeline_navigasi():
    halaman_data_pipeline(_akhir_aktif())


def main():
    akhir, jumlah_jam = None, 0
    if tabel_ada("mart_topik_hourly"):
        hasil_akhir = query("SELECT MAX(jam_utc) AS jam FROM mart_topik_hourly")
        akhir = hasil_akhir["jam"].iloc[0] if not hasil_akhir.empty else None
        akhir = None if pd.isna(akhir) else akhir
        jumlah_jam = int(query("SELECT COUNT(*) AS n FROM etl_log")["n"].iloc[0]) if tabel_ada("etl_log") else 0

    st.session_state["_wiki_pulse_akhir"] = akhir
    st.session_state["_wiki_pulse_jumlah_jam"] = jumlah_jam

    # Empat kelompok analisis utama + satu halaman operasional data.
    # Tren dan lonjakan berada dalam satu halaman karena keduanya menganalisis
    # dinamika perhatian topik dari perspektif berbeda.
    page_ringkasan = st.Page(
        halaman_ringkasan_navigasi, title="Ringkasan", url_path="ringkasan", default=True
    )
    page_topik = st.Page(
        halaman_topik_lonjakan_navigasi, title="Topik & Lonjakan", url_path="topik-lonjakan"
    )
    page_artikel = st.Page(
        halaman_eksplorasi_artikel_navigasi, title="Eksplorasi Artikel", url_path="artikel"
    )
    page_forecast = st.Page(
        halaman_forecasting_navigasi, title="Forecasting", url_path="forecasting"
    )
    page_data = st.Page(
        halaman_data_pipeline_navigasi, title="Data & Pipeline", url_path="data-pipeline"
    )

    halaman_menu = [
        (page_ringkasan, "Ringkasan"),
        (page_topik, "Topik & Lonjakan"),
        (page_artikel, "Eksplorasi Artikel"),
        (page_forecast, "Forecasting"),
        (page_data, "Data & Pipeline"),
    ]

    # `position='hidden'` mencegah navigasi otomatis Streamlit muncul di atas;
    # tautan halaman ditampilkan manual di bawah judul Menu pada sidebar.
    navigasi = st.navigation(
        [page_ringkasan, page_topik, page_artikel, page_forecast, page_data],
        position="hidden",
    )
    sidebar(akhir, jumlah_jam, halaman_menu)
    navigasi.run()


try:
    main()
except psycopg2.OperationalError:
    if alamat_cloud():
        st.error("Tidak bisa terhubung ke database cloud. Coba klik Muat ulang data sebentar lagi; "
                 "kalau tetap gagal, cek WIKI_DB_URL di Settings > Secrets aplikasi ini.")
    else:
        st.error("Tidak bisa terhubung ke database. Pastikan container wiki-target-postgres menyala "
                 "(cek dengan docker compose ps), lalu klik Muat ulang data.")
