-- ==============================================================================
-- UPSERT HARIAN: staging_topik_daily -> fact_topik_daily
-- ==============================================================================
-- Staging selalu berisi hasil hitung ulang SELURUH histori dengan peta topik terbaru.
-- Jadi baris lama di rentang tanggal yang sama dihapus dulu (supaya topik yang
-- isinya berubah tidak menyisakan angka lama), lalu diisi ulang. Semua dalam satu
-- transaksi (Airflow menjalankan file ini dalam satu transaksi), jadi kalau gagal
-- di tengah, data lama tetap utuh.

DELETE FROM fact_topik_daily
WHERE tanggal BETWEEN (SELECT MIN(tanggal) FROM staging_topik_daily)
                  AND (SELECT MAX(tanggal) FROM staging_topik_daily);

INSERT INTO fact_topik_daily (tanggal, topik, views, jumlah_artikel)
SELECT DISTINCT ON (tanggal, topik)
    tanggal, topik, views, jumlah_artikel
FROM staging_topik_daily
ORDER BY tanggal, topik
ON CONFLICT (tanggal, topik)
DO UPDATE SET
    views          = EXCLUDED.views,
    jumlah_artikel = EXCLUDED.jumlah_artikel;
