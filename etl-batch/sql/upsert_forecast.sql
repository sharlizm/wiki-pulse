-- ==============================================================================
-- SIMPAN HASIL MODEL: staging -> mart (diganti penuh setiap kali model dilatih ulang)
-- ==============================================================================
-- Hasil model adalah "foto" terbaru, jadi isi lama dihapus lalu diganti dengan yang
-- baru. Airflow menjalankan file ini dalam satu transaksi: kalau gagal di tengah,
-- isi lama tetap utuh.

DELETE FROM mart_forecast_daily;
INSERT INTO mart_forecast_daily (tanggal, topik, model, jenis, prediksi, aktual, fold, dibuat_pada)
SELECT DISTINCT ON (tanggal, topik, model, jenis)
    tanggal, topik, model, jenis, ROUND(prediksi::numeric, 2), aktual, fold, NOW()
FROM staging_forecast_daily
ORDER BY tanggal, topik, model, jenis;

DELETE FROM mart_evaluasi_model;
INSERT INTO mart_evaluasi_model (topik, model, mape, rmse, mae, n_hari, terbaik, dibuat_pada)
SELECT DISTINCT ON (topik, model)
    topik, model, ROUND(mape::numeric, 2), ROUND(rmse::numeric, 2), ROUND(mae::numeric, 2),
    n_hari, terbaik, NOW()
FROM staging_evaluasi_model
ORDER BY topik, model;

DELETE FROM mart_feature_importance;
INSERT INTO mart_feature_importance (fitur, importance, dibuat_pada)
SELECT DISTINCT ON (fitur) fitur, ROUND(importance::numeric, 6), NOW()
FROM staging_feature_importance
ORDER BY fitur;
