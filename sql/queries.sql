-- ============================================================
-- queries.sql
-- Kumpulan query SQL berguna untuk mengeksplorasi data
-- Jalankan di psql atau database client seperti DBeaver/TablePlus
-- ============================================================

-- ----------------------------------------------------------
-- KONEKSI
-- psql -h localhost -p 5432 -U airflow -d news_db
-- Password: airflow
-- ----------------------------------------------------------


-- ============================================================
-- 1. EKSPLORASI DASAR
-- ============================================================

-- Lihat semua artikel (10 terbaru)
SELECT
    id,
    title,
    source_name,
    topic,
    sentiment_label,
    sentiment_score,
    published_at
FROM news_articles
ORDER BY published_at DESC
LIMIT 10;


-- Hitung total artikel
SELECT COUNT(*) AS total_articles FROM news_articles;


-- Cek struktur tabel
\d news_articles


-- ============================================================
-- 2. ANALISIS SENTIMEN
-- ============================================================

-- Distribusi sentiment per topik
SELECT
    topic,
    sentiment_label,
    COUNT(*) AS article_count,
    ROUND(AVG(sentiment_score)::numeric, 4) AS avg_score
FROM news_articles
GROUP BY topic, sentiment_label
ORDER BY topic, sentiment_label;


-- Artikel paling positif
SELECT
    title,
    source_name,
    topic,
    sentiment_score
FROM news_articles
WHERE sentiment_label = 'positive'
ORDER BY sentiment_score DESC
LIMIT 10;


-- Artikel paling negatif
SELECT
    title,
    source_name,
    topic,
    sentiment_score
FROM news_articles
WHERE sentiment_label = 'negative'
ORDER BY sentiment_score ASC
LIMIT 10;


-- Rata-rata sentimen per topik
SELECT
    topic,
    ROUND(AVG(sentiment_score)::numeric, 4) AS avg_sentiment,
    COUNT(*) AS total_articles,
    SUM(CASE WHEN sentiment_label = 'positive' THEN 1 ELSE 0 END) AS positive,
    SUM(CASE WHEN sentiment_label = 'neutral' THEN 1 ELSE 0 END) AS neutral,
    SUM(CASE WHEN sentiment_label = 'negative' THEN 1 ELSE 0 END) AS negative
FROM news_articles
GROUP BY topic
ORDER BY avg_sentiment DESC;


-- ============================================================
-- 3. ANALISIS SUMBER BERITA
-- ============================================================

-- Top 10 sumber berita terbanyak
SELECT
    source_name,
    COUNT(*) AS article_count,
    ROUND(AVG(sentiment_score)::numeric, 4) AS avg_sentiment
FROM news_articles
GROUP BY source_name
ORDER BY article_count DESC
LIMIT 10;


-- ============================================================
-- 4. ANALISIS WAKTU
-- ============================================================

-- Artikel per hari
SELECT
    DATE(published_at AT TIME ZONE 'UTC') AS publish_date,
    COUNT(*) AS articles_count,
    ROUND(AVG(sentiment_score)::numeric, 4) AS avg_sentiment
FROM news_articles
GROUP BY DATE(published_at AT TIME ZONE 'UTC')
ORDER BY publish_date DESC
LIMIT 30;


-- Artikel per jam (untuk hari ini)
SELECT
    EXTRACT(HOUR FROM published_at AT TIME ZONE 'UTC') AS hour_of_day,
    COUNT(*) AS articles_count
FROM news_articles
WHERE DATE(published_at AT TIME ZONE 'UTC') = CURRENT_DATE
GROUP BY EXTRACT(HOUR FROM published_at AT TIME ZONE 'UTC')
ORDER BY hour_of_day;


-- ============================================================
-- 5. ETL MONITORING
-- ============================================================

-- Lihat log ETL run
SELECT * FROM etl_run_logs ORDER BY started_at DESC LIMIT 20;


-- Artikel terbaru yang dimasukkan ke database
SELECT
    title,
    source_name,
    sentiment_label,
    created_at
FROM news_articles
ORDER BY created_at DESC
LIMIT 10;


-- Cek apakah ada artikel duplikat (seharusnya tidak ada)
SELECT
    article_url,
    COUNT(*) as count
FROM news_articles
GROUP BY article_url
HAVING COUNT(*) > 1;


-- ============================================================
-- 6. STATISTIK RINGKASAN (Dashboard-style)
-- ============================================================

SELECT
    'Total Articles'    AS metric, CAST(COUNT(*) AS TEXT) AS value
FROM news_articles
UNION ALL
SELECT
    'Unique Sources',   CAST(COUNT(DISTINCT source_name) AS TEXT)
FROM news_articles
UNION ALL
SELECT
    'Positive Articles', CAST(SUM(CASE WHEN sentiment_label = 'positive' THEN 1 ELSE 0 END) AS TEXT)
FROM news_articles
UNION ALL
SELECT
    'Neutral Articles',  CAST(SUM(CASE WHEN sentiment_label = 'neutral' THEN 1 ELSE 0 END) AS TEXT)
FROM news_articles
UNION ALL
SELECT
    'Negative Articles', CAST(SUM(CASE WHEN sentiment_label = 'negative' THEN 1 ELSE 0 END) AS TEXT)
FROM news_articles
UNION ALL
SELECT
    'Avg Sentiment Score', CAST(ROUND(AVG(sentiment_score)::numeric, 4) AS TEXT)
FROM news_articles;
