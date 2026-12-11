-- ==============================================================================
-- UPSERT: staging (hasil PySpark) -> fact & mart
-- ==============================================================================
-- DISTINCT ON = pengaman: 1 baris per kunci, supaya ON CONFLICT tidak error
-- "cannot affect row a second time" kalau staging kebetulan berisi kunci ganda.
-- ON CONFLICT DO UPDATE = kalau jam yang sama diproses ulang, datanya diperbarui,
-- bukan ditambah (tidak ada duplikat).

-- 1. Artikel per jam
INSERT INTO fact_artikel_hourly
    (jam_utc, judul, topik, sumber_topik, views, views_desktop, views_mobile, peringkat)
SELECT DISTINCT ON (jam_utc, judul)
    jam_utc, judul, topik, sumber_topik, views, views_desktop, views_mobile, peringkat
FROM staging_artikel_hourly
ORDER BY jam_utc, judul
ON CONFLICT (jam_utc, judul)
DO UPDATE SET
    topik         = EXCLUDED.topik,
    sumber_topik  = EXCLUDED.sumber_topik,
    views         = EXCLUDED.views,
    views_desktop = EXCLUDED.views_desktop,
    views_mobile  = EXCLUDED.views_mobile,
    peringkat     = EXCLUDED.peringkat;

-- 2. Topik per jam
INSERT INTO mart_topik_hourly (jam_utc, topik, views, jumlah_artikel)
SELECT DISTINCT ON (jam_utc, topik)
    jam_utc, topik, views, jumlah_artikel
FROM staging_topik_hourly
ORDER BY jam_utc, topik
ON CONFLICT (jam_utc, topik)
DO UPDATE SET
    views          = EXCLUDED.views,
    jumlah_artikel = EXCLUDED.jumlah_artikel;

-- 3. Catat jam yang sudah diproses
INSERT INTO etl_log (jam_utc, nama_file, baris_total, baris_idwiki, views_idwiki, diproses_pada)
SELECT DISTINCT ON (jam_utc)
    jam_utc, nama_file, baris_total, baris_idwiki, views_idwiki, NOW()
FROM staging_etl_log
ORDER BY jam_utc
ON CONFLICT (jam_utc)
DO UPDATE SET
    nama_file     = EXCLUDED.nama_file,
    baris_total   = EXCLUDED.baris_total,
    baris_idwiki  = EXCLUDED.baris_idwiki,
    views_idwiki  = EXCLUDED.views_idwiki,
    diproses_pada = NOW();
