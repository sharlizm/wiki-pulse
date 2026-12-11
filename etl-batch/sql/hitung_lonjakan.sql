-- ==============================================================================
-- DETEKSI LONJAKAN PER TOPIK
-- ==============================================================================
-- Untuk setiap topik di jam yang baru diproses, views dibandingkan dengan:
--   1) jam yang sama pada 7 hari sebelumnya (kalau minimal ada 3 data), atau
--   2) 24 jam sebelumnya (kalau data 7 hari belum cukup, minimal 6 data).
-- z_score = (views - rata-rata) / simpangan baku
-- rasio   = views / rata-rata
-- Status:
--   melonjak : z >= 3 dan rasio >= 1.5
--   naik     : z >= 2
--   turun    : z <= -2
--   normal   : selain itu
--   belum_cukup_data : pembanding belum cukup (awal-awal pipeline berjalan)

INSERT INTO mart_lonjakan_hourly
    (jam_utc, topik, views, baseline, simpangan, jenis_baseline, z_score, rasio, status)
SELECT
    s.jam_utc,
    s.topik,
    s.views,
    ROUND(b.rata::numeric, 2),
    ROUND(b.simpangan::numeric, 2),
    b.jenis,
    ROUND(((s.views - b.rata) / NULLIF(b.simpangan, 0))::numeric, 2),
    ROUND((s.views / NULLIF(b.rata, 0))::numeric, 2),
    CASE
        WHEN b.jenis = 'belum_cukup_data' THEN 'belum_cukup_data'
        WHEN (s.views - b.rata) / NULLIF(b.simpangan, 0) >= 3
             AND s.views / NULLIF(b.rata, 0) >= 1.5 THEN 'melonjak'
        WHEN (s.views - b.rata) / NULLIF(b.simpangan, 0) >= 2 THEN 'naik'
        WHEN (s.views - b.rata) / NULLIF(b.simpangan, 0) <= -2 THEN 'turun'
        ELSE 'normal'
    END
FROM (
    SELECT DISTINCT ON (jam_utc, topik) jam_utc, topik, views
    FROM staging_topik_hourly
    ORDER BY jam_utc, topik
) s
CROSS JOIN LATERAL (
    -- Pembanding 1: jam yang sama, 7 hari terakhir
    SELECT AVG(m.views)::float AS rata, STDDEV_SAMP(m.views)::float AS simpangan, COUNT(*) AS n
    FROM mart_topik_hourly m
    WHERE m.topik = s.topik
      AND m.jam_utc >= s.jam_utc - INTERVAL '7 days'
      AND m.jam_utc <  s.jam_utc
      AND EXTRACT(HOUR FROM m.jam_utc) = EXTRACT(HOUR FROM s.jam_utc)
) mingguan
CROSS JOIN LATERAL (
    -- Pembanding 2: 24 jam terakhir
    SELECT AVG(m.views)::float AS rata, STDDEV_SAMP(m.views)::float AS simpangan, COUNT(*) AS n
    FROM mart_topik_hourly m
    WHERE m.topik = s.topik
      AND m.jam_utc >= s.jam_utc - INTERVAL '24 hours'
      AND m.jam_utc <  s.jam_utc
) harian
CROSS JOIN LATERAL (
    SELECT
        CASE WHEN mingguan.n >= 3 THEN mingguan.rata
             WHEN harian.n >= 6   THEN harian.rata END AS rata,
        CASE WHEN mingguan.n >= 3 THEN mingguan.simpangan
             WHEN harian.n >= 6   THEN harian.simpangan END AS simpangan,
        CASE WHEN mingguan.n >= 3 THEN 'jam_sama_7_hari'
             WHEN harian.n >= 6   THEN '24_jam_terakhir'
             ELSE 'belum_cukup_data' END AS jenis
) b
ON CONFLICT (jam_utc, topik)
DO UPDATE SET
    views          = EXCLUDED.views,
    baseline       = EXCLUDED.baseline,
    simpangan      = EXCLUDED.simpangan,
    jenis_baseline = EXCLUDED.jenis_baseline,
    z_score        = EXCLUDED.z_score,
    rasio          = EXCLUDED.rasio,
    status         = EXCLUDED.status;
