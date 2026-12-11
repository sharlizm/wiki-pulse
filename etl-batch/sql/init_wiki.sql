-- ==============================================================================
-- STRUKTUR DATA WAREHOUSE: WIKI PULSE INDONESIA
-- ==============================================================================
-- Dijalankan otomatis saat container target-postgres PERTAMA KALI hidup, dan juga
-- oleh task create_warehouse_tables di DAG (semua memakai IF NOT EXISTS, jadi aman
-- dijalankan berkali-kali).
--
-- Lapisan:
--   dim_*      : tabel dimensi (referensi)
--   staging_*  : hasil mentah PySpark, ditimpa setiap run (dibuat otomatis oleh Spark)
--   fact_*     : data detail final (hasil upsert dari staging)
--   mart_*     : data agregat siap pakai dashboard
--   etl_log    : catatan jam mana saja yang sudah diproses
-- Semua kolom jam_utc disimpan dalam UTC; jam_wib = jam_utc + 7 jam.
-- ==============================================================================

-- 1. DIMENSI: artikel -> topik (diisi script bangun_peta_topik.py)
CREATE TABLE IF NOT EXISTS dim_artikel_topik (
    judul          TEXT PRIMARY KEY,         -- judul artikel, spasi diganti "_"
    topik          VARCHAR(40) NOT NULL,     -- kode topik, misal 'bencana'
    kategori_asal  TEXT                      -- kategori Wikipedia tempat artikel ditemukan
);

-- 2. FAKTA: views per artikel per jam
--    Hanya artikel bertopik + 500 artikel teratas per jam (data lengkap ada di Parquet)
CREATE TABLE IF NOT EXISTS fact_artikel_hourly (
    jam_utc        TIMESTAMP    NOT NULL,
    jam_wib        TIMESTAMP    GENERATED ALWAYS AS (jam_utc + INTERVAL '7 hours') STORED,
    judul          TEXT         NOT NULL,
    topik          VARCHAR(40)  NOT NULL,
    sumber_topik   VARCHAR(20)  NOT NULL,    -- kategori / pola_judul / lainnya
    views          BIGINT       NOT NULL,
    views_desktop  BIGINT       NOT NULL,
    views_mobile   BIGINT       NOT NULL,
    peringkat      INT          NOT NULL,    -- peringkat artikel di jam itu (1 = terbanyak)
    -- [SINTAKS KUNCI: COMPOSITE PRIMARY KEY] syarat UPSERT tidak membuat baris ganda
    PRIMARY KEY (jam_utc, judul)
);
CREATE INDEX IF NOT EXISTS idx_fact_artikel_topik ON fact_artikel_hourly (topik, jam_utc);

-- 3. MART: total views per topik per jam (+ baris topik 'semua' = total idwiki)
CREATE TABLE IF NOT EXISTS mart_topik_hourly (
    jam_utc         TIMESTAMP    NOT NULL,
    jam_wib         TIMESTAMP    GENERATED ALWAYS AS (jam_utc + INTERVAL '7 hours') STORED,
    topik           VARCHAR(40)  NOT NULL,
    views           BIGINT       NOT NULL,
    jumlah_artikel  INT          NOT NULL,
    PRIMARY KEY (jam_utc, topik)
);

-- 4. MART: skor lonjakan per topik per jam
CREATE TABLE IF NOT EXISTS mart_lonjakan_hourly (
    jam_utc         TIMESTAMP    NOT NULL,
    jam_wib         TIMESTAMP    GENERATED ALWAYS AS (jam_utc + INTERVAL '7 hours') STORED,
    topik           VARCHAR(40)  NOT NULL,
    views           BIGINT       NOT NULL,
    baseline        NUMERIC(14, 2),          -- rata-rata pembanding
    simpangan       NUMERIC(14, 2),          -- simpangan baku pembanding
    jenis_baseline  VARCHAR(30),             -- jam_sama_7_hari / 24_jam_terakhir / belum_cukup_data
    z_score         NUMERIC(8, 2),
    rasio           NUMERIC(8, 2),           -- views / baseline
    status          VARCHAR(20)  NOT NULL,   -- melonjak / naik / normal / turun / belum_cukup_data
    PRIMARY KEY (jam_utc, topik)
);

-- 5. FAKTA HARIAN per topik sejak 2020 (diisi DAG wiki_histori_forecast, bahan forecasting)
CREATE TABLE IF NOT EXISTS fact_topik_daily (
    tanggal         DATE         NOT NULL,
    topik           VARCHAR(40)  NOT NULL,
    views           BIGINT       NOT NULL,
    PRIMARY KEY (tanggal, topik)
);
ALTER TABLE fact_topik_daily ADD COLUMN IF NOT EXISTS jumlah_artikel INT;

-- 5b. MART FORECAST: hasil uji (prediksi vs aktual) dan prediksi 7 hari ke depan
CREATE TABLE IF NOT EXISTS mart_forecast_daily (
    tanggal         DATE         NOT NULL,
    topik           VARCHAR(40)  NOT NULL,
    model           VARCHAR(40)  NOT NULL,   -- seasonal_naive / linear_regression / gbt
    jenis           VARCHAR(20)  NOT NULL,   -- uji (walk-forward) / masa_depan
    prediksi        NUMERIC(16, 2) NOT NULL,
    aktual          BIGINT,                  -- NULL untuk masa_depan
    fold            INT,                     -- minggu ke berapa dalam walk-forward
    dibuat_pada     TIMESTAMP    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tanggal, topik, model, jenis)
);

-- 5c. MART EVALUASI MODEL per topik (topik 'SEMUA_TOPIK' = gabungan)
CREATE TABLE IF NOT EXISTS mart_evaluasi_model (
    topik           VARCHAR(40)  NOT NULL,
    model           VARCHAR(40)  NOT NULL,
    mape            NUMERIC(8, 2),           -- persen
    rmse            NUMERIC(16, 2),
    mae             NUMERIC(16, 2),
    n_hari          INT,
    terbaik         BOOLEAN      NOT NULL DEFAULT FALSE,
    dibuat_pada     TIMESTAMP    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (topik, model)
);

-- 5d. MART FEATURE IMPORTANCE dari model GBT
CREATE TABLE IF NOT EXISTS mart_feature_importance (
    fitur           VARCHAR(60)  PRIMARY KEY,
    importance      NUMERIC(10, 6) NOT NULL,
    dibuat_pada     TIMESTAMP    NOT NULL DEFAULT NOW()
);

-- 6. LOG ETL: jam yang sudah diproses + ukuran datanya
CREATE TABLE IF NOT EXISTS etl_log (
    jam_utc         TIMESTAMP    PRIMARY KEY,
    nama_file       TEXT         NOT NULL,
    baris_total     BIGINT       NOT NULL,   -- baris semua wiki di file mentah
    baris_idwiki    BIGINT       NOT NULL,   -- baris Wikipedia Indonesia
    views_idwiki    BIGINT       NOT NULL,
    diproses_pada   TIMESTAMP    NOT NULL DEFAULT NOW()
);

-- 7. VIEW untuk dashboard: artikel teratas di jam terakhir yang sudah diproses
CREATE OR REPLACE VIEW v_top_artikel_terbaru AS
SELECT f.jam_wib, f.peringkat, f.judul, f.topik, f.views
FROM fact_artikel_hourly f
WHERE f.jam_utc = (SELECT MAX(jam_utc) FROM fact_artikel_hourly)
ORDER BY f.peringkat;
