-- ============================================================
-- create_tables.sql
-- DDL (Data Definition Language) untuk membuat tabel
-- Dieksekusi otomatis saat PostgreSQL container pertama dibuat
-- ============================================================

-- Pastikan kita bekerja di database yang benar
\c news_db;

-- ----------------------------------------------------------
-- TABEL: news_articles
-- Tabel utama untuk menyimpan hasil pipeline ETL
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS news_articles (
    -- Primary key: auto-increment integer
    id              SERIAL PRIMARY KEY,

    -- Judul berita (wajib ada, tidak boleh kosong)
    title           TEXT NOT NULL,

    -- Deskripsi / ringkasan berita (boleh kosong)
    description     TEXT,

    -- Nama sumber berita (contoh: "TechCrunch", "BBC News")
    source_name     VARCHAR(255),

    -- Tanggal dan waktu publikasi dari API
    published_at    TIMESTAMP WITH TIME ZONE,

    -- Topik pencarian (technology / AI / cryptocurrency)
    topic           VARCHAR(100),

    -- URL artikel asli
    article_url     TEXT UNIQUE,  -- UNIQUE mencegah duplikat artikel

    -- Hasil sentiment analysis
    sentiment_label VARCHAR(20),  -- 'positive', 'neutral', 'negative'
    sentiment_score FLOAT,        -- Nilai antara -1.0 (negatif) sampai 1.0 (positif)

    -- Timestamp kapan record ini dibuat di database kita
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- ----------------------------------------------------------
-- INDEX: Mempercepat query yang sering dipakai
-- ----------------------------------------------------------

-- Index untuk filter berdasarkan topik
CREATE INDEX IF NOT EXISTS idx_news_topic
    ON news_articles(topic);

-- Index untuk filter berdasarkan sentiment
CREATE INDEX IF NOT EXISTS idx_news_sentiment
    ON news_articles(sentiment_label);

-- Index untuk sorting/filter berdasarkan tanggal publikasi
CREATE INDEX IF NOT EXISTS idx_news_published_at
    ON news_articles(published_at DESC);

-- ----------------------------------------------------------
-- TABEL: etl_run_logs
-- Mencatat setiap kali pipeline berjalan (untuk monitoring)
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl_run_logs (
    id              SERIAL PRIMARY KEY,
    run_id          VARCHAR(255),       -- Airflow run ID
    dag_id          VARCHAR(255),       -- Nama DAG
    task_id         VARCHAR(255),       -- Nama task
    status          VARCHAR(50),        -- 'success', 'failed'
    records_count   INTEGER DEFAULT 0,  -- Jumlah record yang diproses
    error_message   TEXT,               -- Pesan error jika gagal
    started_at      TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    finished_at     TIMESTAMP WITH TIME ZONE
);

-- ----------------------------------------------------------
-- TAMPILKAN konfirmasi tabel berhasil dibuat
-- ----------------------------------------------------------
DO $$
BEGIN
    RAISE NOTICE 'Tables created successfully in news_db!';
    RAISE NOTICE 'Tables: news_articles, etl_run_logs';
END $$;
