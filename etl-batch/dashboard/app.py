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
import os
import re
from datetime import timedelta

import pandas as pd
import plotly.graph_objects as go
import psycopg2
import streamlit as st
import streamlit.components.v1 as components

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

# Judul yang tidak ditampilkan (konten dewasa). Datanya tetap ada di database.
POLA_DISEMBUNYIKAN = re.compile(
    r"(xnxx|xvideos|xhamster|pornhub|redtube|youporn|onlyfans|bokep|hentai|brazzers|"
    r"chaturbate|spankbang|jav_|^jav$|^sex$|^seks$|^porn$|^bugil|^telanjang)",
    re.IGNORECASE,
)

st.set_page_config(page_title="Wiki Pulse Indonesia", page_icon="static/favicon.svg", layout="wide",
                   initial_sidebar_state="auto")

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
  padding:20px; box-shadow:none;
}}
[data-testid="stHorizontalBlock"]:has([class*="st-key-kartu"]) {{align-items:stretch;}}
[data-testid="stColumn"] div:has([class*="st-key-kartu"]) {{height:100%;}}
.kartu-judul {{display:flex; justify-content:space-between; align-items:baseline; gap:12px;}}
.kartu-judul h3 {{font-family:var(--f-teks); font-size:15px; font-weight:650; letter-spacing:-0.005em; color:var(--tinta);
  margin:0; padding:0; line-height:1.3;}}
.kartu-judul .kanan {{font-size:12px; color:var(--samar); white-space:nowrap;}}
.kartu-ket {{font-size:13px; color:var(--redup); line-height:1.5; margin-top:4px;}}
.kartu-catatan {{font-size:12px; color:var(--samar); line-height:1.5; margin-top:12px;}}

/* ---- kartu metrik ---- */
.grid-metrik {{display:grid; grid-template-columns:repeat(4, minmax(0,1fr)); gap:16px;}}
@media (max-width: 1100px) {{.grid-metrik {{grid-template-columns:repeat(2, minmax(0,1fr));}}}}
@media (max-width: 560px) {{.grid-metrik {{grid-template-columns:1fr 1fr; gap:12px;}} .grid-metrik .kartu {{padding:16px;}}
  .metrik .angka {{font-size:26px;}} .metrik .bawah {{flex-wrap:wrap;}}
  .block-container {{padding:56px 16px 40px 16px;}} .kepala h1 {{font-size:28px;}}}}
.metrik .label {{font-size:13px; font-weight:500; color:var(--redup);}}
.metrik .angka {{font-family:var(--f-judul); font-size:36px; font-weight:650; letter-spacing:-0.035em; line-height:1.05;
  color:var(--tinta); margin-top:12px; font-variation-settings:'opsz' 96;}}
.metrik .angka small {{font-family:var(--f-teks); font-size:15px; font-weight:500; letter-spacing:0; color:var(--redup); margin-left:4px;}}
.metrik .bawah {{display:flex; align-items:center; gap:8px; margin-top:12px; font-size:12px; color:var(--samar);}}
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
            return pd.DataFrame(cur.fetchall(), columns=kolom)
    finally:
        conn.close()


def tabel_ada(nama):
    return bool(query("SELECT to_regclass(%s) IS NOT NULL AS ada", (f"public.{nama}",))["ada"].iloc[0])


def nama_topik(kode):
    return TOPIK[kode][0] if kode in TOPIK else NAMA_KHUSUS.get(kode, kode)


def warna_topik(kode):
    return TOPIK[kode][1] if kode in TOPIK else SAMAR


def disembunyikan(judul):
    return bool(POLA_DISEMBUNYIKAN.search(judul or ""))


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
    return (f"<div class='kartu metrik'><div class='label'>{label}</div>"
            f"<div class='angka'>{nilai}{f'<small>{satuan}</small>' if satuan else ''}</div>"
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
def sidebar(akhir, jumlah_jam):
    with st.sidebar:
        tampil_html(f"""
        <div class="sb-merek">
          <svg width="34" height="34" viewBox="0 0 34 34" aria-hidden="true">
            <rect width="34" height="34" rx="8" fill="{MUSTARD}"/>
            <polyline points="6,19 11,19 14,11 19,25 22,16 28,16" fill="none" stroke="{TINTA}"
              stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round"/>
          </svg>
          <div><div class="nama">Wiki Pulse</div><div class="ket">Wikipedia Indonesia</div></div>
        </div>
        <div class="sb-judul">Menu</div>""")
        halaman = st.radio("Halaman", ["Pantauan per jam", "Perkiraan 7 hari"], label_visibility="collapsed")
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
    return halaman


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
            skor = bagian["rasio"].fillna(bagian["z_score"])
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
                + kartu_metrik("Pembaca artikel bertopik", angka(bertopik / total * 100, 1), "%",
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
              <div class="label"><span class="titik-hidup"></span>Paling banyak dibaca pukul {akhir_wib:%H.00} WIB</div>
              <div class="judul"><a href="{link_wiki(top['judul'])}" target="_blank">{judul_rapi(top['judul'])}</a></div>
              <div class="fakta">
                <div><span>Pembaca jam ini</span><b>{angka(top['views'])}</b></div>
                <div><span>Topik</span><b>{nama_topik(tp) if tp in TOPIK else 'Umum'}</b></div>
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
        "Pembaca jam ini dibandingkan jam yang sama selama 7 hari terakhir. Selama data belum cukup, "
        "pembandingnya 24 jam terakhir.")}
    <div class="gulir"><table class="tabel"><thead><tr><th>Topik</th><th>Suasana</th><th class="kanan">Pembaca jam ini</th>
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
            f"{nama_topik(r['topik']) if r['topik'] in TOPIK else 'Umum'}</span></td>"
            f"<td class='angka'>{angka(r['views'])}</td></tr>"
            for i, r in artikel.head(10).iterrows())
        tampil_html(f"""
        <div class="kartu" style="height:100%">{judul_kartu("10 artikel teratas", kanan=f"pukul {akhir_wib:%H.00} WIB")}
        <table class="tabel"><thead><tr><th>#</th><th>Artikel</th><th>Topik</th><th class="kanan">Pembaca</th></tr></thead>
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
                hovertemplate="%{y}<br>%{x|%d/%m %H.%M} WIB<br>%{customdata:,.0f} pembaca"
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
        <div class="kartu" style="height:100%">{judul_kartu("Pembagian pembaca bertopik",
            f"{angka(bertopik)} pembaca jam ini membaca artikel yang masuk salah satu dari 8 topik.")}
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


# ==============================================================================
# HALAMAN 2: PERKIRAAN 7 HARI
# ==============================================================================
def halaman_perkiraan(evaluasi):
    urutan = ["semua"] + list(TOPIK)
    tersedia = [t for t in urutan if t in set(evaluasi["topik"])]
    dibuat = evaluasi["dibuat_pada"].max() + timedelta(hours=7)

    tampil_html(f"""
    <div class="kepala"><div><h1>Perkiraan 7 hari</h1>
    <div class="sub">Perkiraan jumlah pembaca harian per topik dari Spark MLlib. Model dilatih ulang setiap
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
    depan["prediksi"] = depan["prediksi"].astype(float)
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
                + kartu_metrik("Rata-rata pembaca per hari", n_rata, s_rata,
                               chip_delta(selisih, " dibanding 7 hari terakhir"))
                + kartu_metrik("Total 7 hari ke depan", n_total, s_total,
                               f"{angka(depan['prediksi'].sum()) if len(depan) else '-'} kunjungan")
                + kartu_metrik("Hari paling ramai", HARI[t_puncak.weekday()] if t_puncak is not None else "-",
                               tanggal_id(t_puncak, pendek=True) if t_puncak is not None else "",
                               f"{angka(puncak['prediksi']) if puncak is not None else '-'} pembaca")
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
        uji = query("""SELECT tanggal, prediksi FROM mart_forecast_daily
                       WHERE topik = %s AND model = %s AND jenis = 'uji' ORDER BY tanggal""", (topik, model))
        fig = go.Figure()
        if len(depan):
            fig.add_vrect(x0=depan["tanggal"].min() - timedelta(hours=12),
                          x1=depan["tanggal"].max() + timedelta(hours=12),
                          fillcolor=AMBER_50, opacity=1, line_width=0, layer="below")
        fig.add_trace(go.Scatter(x=hist["tanggal"], y=hist["views"], name="Pembaca sebenarnya",
                                 line=dict(color=NAVY, width=1.4 if hari > 365 else 2)))
        if hari <= 365:
            fig.add_trace(go.Scatter(x=uji["tanggal"], y=uji["prediksi"].astype(float),
                                     name="Tebakan saat diuji", line=dict(color=SAMAR, dash="dot", width=1.6)))
        if len(depan):
            fig.add_trace(go.Scatter(x=depan["tanggal"], y=depan["prediksi"], name="Perkiraan 7 hari",
                                     mode="lines+markers", line=dict(color=AMBER, width=3),
                                     marker=dict(size=7, color=AMBER, line=dict(color=TINTA, width=1))))
        st.plotly_chart(gaya_grafik(fig, 380, mulai_nol=False), use_container_width=True, config=GRAFIK_POLOS)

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
        <div class="kartu" style="height:100%">{judul_kartu("Perkiraan per hari", kanan="pembaca")}
        <table class="tabel"><tbody>{rows}</tbody></table>
        <div class="kartu-catatan">Batang lebih muda menandai Sabtu dan Minggu, saat pembaca biasanya turun.</div></div>""")
    with kanan:
        fi = query("""SELECT fitur, importance FROM mart_feature_importance
                      WHERE fitur NOT LIKE 'topik=%%' ORDER BY importance DESC LIMIT 8""")
        isi = ""
        if len(fi):
            total = float(query("SELECT SUM(importance) AS s FROM mart_feature_importance")["s"].iloc[0]) or 1
            maks = float(fi["importance"].max()) or 1
            isi = "".join(
                f"<div class='batang'><span>{NAMA_FITUR.get(r['fitur'], r['fitur'])}</span><div class='jalur'>"
                f"<div class='isi' style='width:{float(r['importance']) / maks * 100:.0f}%'></div></div>"
                f"<span class='nilai'>{float(r['importance']) / total * 100:.0f}%</span></div>"
                for _, r in fi.iterrows())
        tampil_html(f"""
        <div class="kartu" style="height:100%">{judul_kartu("Yang paling memengaruhi perkiraan",
            "Feature importance dari model Gradient Boosted Trees. Pola minggu-minggu sebelumnya paling menentukan.")}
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
    tampil_html(f"""
    <div class="kartu">{judul_kartu("Rapor model",
        "Rata-rata meleset (MAPE). Diuji 8 kali dengan walk-forward: setiap kali model hanya belajar dari data "
        "sebelum minggu yang diuji. Makin kecil makin baik.")}
    <div class="gulir"><table class="tabel"><thead><tr><th>Topik</th>{kepala}</tr></thead><tbody>{rows}</tbody></table></div>
    </div>""")
    with st.expander("Cara membaca perkiraan ini"):
        st.markdown("""
- **Yang diperkirakan:** total pembaca harian semua artikel dalam satu topik, 7 hari ke depan.
- **Tiga model dibandingkan:** *Seasonal naive* (sama dengan minggu lalu, sebagai pembanding),
  *Linear Regression*, dan *Gradient Boosted Trees*. Angka utama memakai model yang paling sedikit meleset
  untuk topik terpilih.
- **Keterbatasan:** topik yang dipicu berita (bencana, olahraga, hukum) sulit diperkirakan karena
  kejadiannya mendadak. Kejadian seperti itu ditangkap oleh halaman Pantauan per jam.
""")


def animasi_angka():
    """Animasi count-up singkat untuk angka ringkasan, sorotan, dan tabel."""
    components.html(
        r"""<!doctype html>
<html>
<body>
<script>
(() => {
  try {
    const host = window.parent;
    const doc = host.document;
    const reducedMotion = host.matchMedia &&
      host.matchMedia('(prefers-reduced-motion: reduce)').matches;
    if (reducedMotion) return;

    const selectors = [
      '.metrik .angka',
      '.metrik .bawah',
      '.sorotan .fakta b',
      '.tabel td.angka',
      '.batang .nilai',
      '.count-up'
    ].join(',');
    const formatterCache = new Map();

    function formatNumber(value, decimals) {
      const key = String(decimals);
      if (!formatterCache.has(key)) {
        formatterCache.set(key, new Intl.NumberFormat('id-ID', {
          minimumFractionDigits: decimals,
          maximumFractionDigits: decimals
        }));
      }
      return formatterCache.get(key).format(value);
    }

    function animateSpan(span, target, decimals) {
      const startValue = target >= 1 ? 1 : 0;
      if (startValue === target || target === 0) return;
      span.dataset.wikiCountUpDone = '1';
      const duration = 680;
      let startTime = null;

      function tick(timestamp) {
        if (startTime === null) startTime = timestamp;
        const progress = Math.min((timestamp - startTime) / duration, 1);
        const eased = 1 - Math.pow(1 - progress, 3);
        const current = startValue + (target - startValue) * eased;
        const rounded = Math.round(current * Math.pow(10, decimals)) /
          Math.pow(10, decimals);
        span.textContent = formatNumber(rounded, decimals);
        if (progress < 1) {
          host.requestAnimationFrame(tick);
        } else {
          span.textContent = formatNumber(target, decimals);
        }
      }
      host.requestAnimationFrame(tick);
    }

    function animateTextNode(node) {
      const raw = node.nodeValue || '';
      if (!raw.trim() || (node.parentElement &&
          node.parentElement.dataset.wikiCountUpDone === '1')) return;

      // Satu elemen dapat memuat beberapa angka, misalnya "20.539 dari 66.431 kunjungan".
      const pattern = /[+\-−]?\s*\d[\d.]*(?:,\d+)?/g;
      const matches = [...raw.matchAll(pattern)];
      if (!matches.length) return;

      const fragment = doc.createDocumentFragment();
      let cursor = 0;
      let changed = false;

      for (const match of matches) {
        const token = match[0];
        const compact = token.replace(/\s/g, '');
        const decimals = compact.includes(',') ? compact.split(',').pop().length : 0;
        const normalized = compact.replace(/−/g, '-').replace(/\./g, '').replace(',', '.');
        const target = Number(normalized);
        if (!Number.isFinite(target)) continue;

        fragment.appendChild(doc.createTextNode(raw.slice(cursor, match.index)));
        const span = doc.createElement('span');
        span.className = 'wiki-count-up-value';
        span.textContent = token;
        fragment.appendChild(span);
        animateSpan(span, target, decimals);
        cursor = match.index + token.length;
        changed = true;
      }

      if (changed) {
        fragment.appendChild(doc.createTextNode(raw.slice(cursor)));
        node.parentNode.replaceChild(fragment, node);
      }
    }

    function startAnimations() {
      doc.querySelectorAll(selectors).forEach((element) => {
        const walker = doc.createTreeWalker(element, host.NodeFilter.SHOW_TEXT);
        const nodes = [];
        while (walker.nextNode()) nodes.push(walker.currentNode);
        nodes.forEach(animateTextNode);
      });
    }

    host.requestAnimationFrame(() => host.requestAnimationFrame(startAnimations));
  } catch (error) {
    // Jika browser membatasi akses iframe, nilai tetap tampil normal tanpa animasi.
  }
})();
</script>
</body>
</html>""",
        height=0,
        scrolling=False,
    )


# ==============================================================================
# JALANKAN
# ==============================================================================
def main():
    akhir, jumlah_jam = None, 0
    if tabel_ada("mart_topik_hourly"):
        akhir = query("SELECT MAX(jam_utc) AS jam FROM mart_topik_hourly")["jam"].iloc[0]
        akhir = None if pd.isna(akhir) else akhir
        jumlah_jam = int(query("SELECT COUNT(*) AS n FROM etl_log")["n"].iloc[0]) if tabel_ada("etl_log") else 0
    halaman = sidebar(akhir, jumlah_jam)

    if halaman == "Pantauan per jam":
        if akhir is None:
            st.info("Belum ada data per jam. Nyalakan DAG wiki_pageviews_hourly di Airflow, "
                    "lalu tunggu run pertama selesai.")
        else:
            halaman_pantauan(akhir)
    else:
        evaluasi = None
        if tabel_ada("mart_evaluasi_model"):
            evaluasi = query("SELECT topik, model, mape, terbaik, dibuat_pada FROM mart_evaluasi_model")
        if evaluasi is None or evaluasi.empty:
            st.info("Hasil model belum ada. Jalankan DAG wiki_histori_forecast di Airflow, "
                    "lalu tunggu sampai selesai.")
        else:
            halaman_perkiraan(evaluasi)


try:
    main()
    animasi_angka()
except psycopg2.OperationalError:
    if alamat_cloud():
        st.error("Tidak bisa terhubung ke database cloud. Coba klik Muat ulang data sebentar lagi; "
                 "kalau tetap gagal, cek WIKI_DB_URL di Settings > Secrets aplikasi ini.")
    else:
        st.error("Tidak bisa terhubung ke database. Pastikan container wiki-target-postgres menyala "
                 "(cek dengan docker compose ps), lalu klik Muat ulang data.")
