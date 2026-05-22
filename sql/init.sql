-- ============================================================
-- init.sql
-- Script ini berjalan pertama kali saat PostgreSQL container
-- dibuat. Tugasnya: membuat database 'airflow' dan 'news_db'
-- karena kita butuh dua database berbeda.
-- ============================================================

-- Buat database untuk Airflow metadata
CREATE DATABASE airflow;

-- Buat database untuk menyimpan hasil ETL kita
CREATE DATABASE news_db;

-- Berikan akses penuh ke user airflow
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;
GRANT ALL PRIVILEGES ON DATABASE news_db TO airflow;
