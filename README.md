# Global News ETL Pipeline

---

## Overview

**Global News ETL Pipeline** adalah data pipeline otomatis berbasis Apache Airflow yang dirancang untuk memantau dan menganalisis tren sentimen berita global secara berkala setiap satu jam. Pipeline ini mengubah data berita mentah yang tidak terstruktur dari API menjadi dataset analitik yang bersih, bebas duplikat, dan siap di-query di PostgreSQL.

Secara ringkas, pipeline ini menjalankan empat tahap utama:

1. **Extract** — Mengambil artikel berita terbaru dari NewsAPI dengan topik *technology*, *artificial intelligence*, dan *cryptocurrency*
2. **Transform** — Membersihkan data mentah melalui flattening JSON, deduplication, penanganan nilai kosong, dan standarisasi timezone UTC
3. **Analyze** — Menganalisis sentimen setiap artikel menggunakan VADER NLP untuk menghasilkan skor dan label sentimen
4. **Load** — Memuat data terstruktur ke PostgreSQL secara idempotent dan terjadwal otomatis setiap jam

Project ini mendemonstrasikan konsep inti Data Engineering, mulai dari pipeline orchestration, data lake raw storage, schema enforcement, hingga containerization yang mendekati standar production.

---

## Architecture

<img src="photo/architecture.jpg" width="800">

---

## Tech Stack

| Component        | Technology            | Purpose                                         |
| ---------------- | --------------------- | ----------------------------------------------- |
| Orchestration    | Apache Airflow 2.8    | Menjadwalkan dan memonitor ETL pipeline         |
| Language         | Python 3.11           | Digunakan untuk seluruh script pipeline         |
| Data Processing  | Pandas                | Data cleaning & transformation                  |
| NLP              | VADER Sentiment       | Sentiment scoring untuk teks berita             |
| Database         | PostgreSQL 15         | Menyimpan processed news articles               |
| DB Connector     | SQLAlchemy + psycopg2 | Interface antara Python dan PostgreSQL          |
| Containerization | Docker Compose        | Menjalankan seluruh service dengan satu command |
| Data Source      | NewsAPI               | API penyedia artikel berita                     |

---

## Pipeline Walkthrough

DAG `global_news_etl_pipeline` berjalan otomatis setiap satu jam (`0 * * * *`) dengan `retries=2` (jeda 5 menit) dan `max_active_runs=1`. Alur eksekusi diapit oleh visual marker `start` dan `end` (`EmptyOperator`), dengan pertukaran path file antar-task melalui **Airflow XCom** agar metadata database Airflow tetap ringan.

### Task 1: `extract_news`

* Terhubung ke endpoint `/v2/everything` milik NewsAPI dengan timeout 30 detik dan error handling per topik
* Mengambil hingga 20 artikel terbaru untuk setiap topik (*technology*, *artificial intelligence*, *cryptocurrency*)
* Menambahkan metadata `_topic` dan `_fetched_at` (UTC) ke setiap artikel
* Menyimpan raw JSON ke `data/raw/news_raw_YYYYMMDD_HHMMSS.json` (pola Data Lake agar data asli dapat di-replay)
* Mengirim path file raw ke task berikutnya melalui **Airflow XCom**

### Task 2: `transform_news`

* Memuat raw JSON dari path yang diterima melalui XCom
* Melakukan flatten pada field bertingkat `source.name` menjadi `source_name`
* Menghapus artikel tanpa title, title kurang dari 10 karakter, tanpa URL, atau tanggal tidak valid
* Menghapus artikel duplikat berdasarkan `article_url`
* Mengisi nilai null pada `description` dan `source_name` dengan nilai default serta merapikan whitespace
* Mengubah string `publishedAt` menjadi timezone-aware datetime (UTC)
* Menyimpan hasil pembersihan ke `data/processed/news_processed_YYYYMMDD_HHMMSS.csv`

### Task 3: `analyze_sentiment`

* Memuat processed CSV dari path yang diterima melalui XCom
* Menggunakan **VADER (Valence Aware Dictionary and sEntiment Reasoner)** yang dioptimalkan untuk teks pendek seperti headline berita
* Menganalisis gabungan teks `title` (bobot 2x) dan `description` (bobot 1x)
* Menghasilkan `sentiment_score` (compound score antara `-1.0` hingga `+1.0`)
* Menentukan `sentiment_label`: `positive` (`>= 0.05`), `negative` (`<= -0.05`), atau `neutral`
* Menyimpan CSV yang telah diperbarui kembali ke folder processed

### Task 4: `load_to_postgres`

* Terhubung ke PostgreSQL melalui SQLAlchemy dengan connection pooling (`pool_pre_ping=True`)
* Memuat data per batch (100 baris) di dalam transaksi database
* Melakukan insert idempotent menggunakan `INSERT ... ON CONFLICT (article_url) DO NOTHING` sehingga aman dijalankan berulang kali tanpa menghasilkan duplikat
* Mencatat ringkasan statistik tabel di log setelah proses load selesai

---

## Screenshots

### Airflow DAG

<img src="photo/airflow_dag.png" width="800">

### Sentiment Records

<img src="photo/records.png" width="800">

---

## Database Schema

Tabel utama `news_articles` dilengkapi constraint `UNIQUE` pada `article_url` serta index pada kolom `topic`, `sentiment_label`, dan `published_at DESC` untuk mempercepat query analitik.

```sql
TABLE news_articles (
    id              SERIAL PRIMARY KEY,
    title           TEXT NOT NULL,
    description     TEXT,
    source_name     VARCHAR(255),
    published_at    TIMESTAMP WITH TIME ZONE,
    topic           VARCHAR(100),          -- technology / artificial intelligence / cryptocurrency
    article_url     TEXT UNIQUE,
    sentiment_label VARCHAR(20),           -- positive / neutral / negative
    sentiment_score FLOAT,                 -- -1.0 to +1.0
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);
```

Skema lengkap (termasuk index dan tabel `etl_run_logs`) tersedia di `sql/create_tables.sql`.

---

## Exploring the Data

Terhubung langsung ke PostgreSQL:

```bash
docker exec -it news_etl_postgres psql -U airflow -d news_db
```

Contoh query analitik:

```sql
-- Artikel dengan sentimen positif tertinggi
SELECT title, source_name, sentiment_score
FROM news_articles
WHERE sentiment_label = 'positive'
ORDER BY sentiment_score DESC
LIMIT 5;

-- Distribusi sentimen berdasarkan topik
SELECT topic, sentiment_label, COUNT(*) AS count
FROM news_articles
GROUP BY topic, sentiment_label
ORDER BY topic;

-- Sumber berita paling aktif
SELECT source_name, COUNT(*) AS articles
FROM news_articles
GROUP BY source_name
ORDER BY articles DESC
LIMIT 10;
```

Lihat `sql/queries.sql` untuk kumpulan query eksplorasi yang lebih lengkap.

---

## Key Concepts Demonstrated

| Concept                     | Implementation                                                       |
| --------------------------- | -------------------------------------------------------------------- |
| **ETL Pattern**             | Extract, Transform, Analyze, dan Load sebagai modul terpisah         |
| **Orchestration**           | Apache Airflow DAG dengan scheduled hourly runs dan retry mechanism  |
| **XCom (File-Path Passing)**| Pertukaran path file antar task agar metadata DB tetap ringan        |
| **Idempotency**             | `ON CONFLICT (article_url) DO NOTHING` mencegah duplicate inserts    |
| **Data Lake Pattern**       | Raw JSON selalu disimpan sebelum transformasi untuk replayability    |
| **Schema Enforcement**      | Pemilihan kolom, deduplication, dan konversi tipe data secara ketat  |
| **NLP Feature Engineering** | Menambahkan `sentiment_label` dan `sentiment_score` ke data berita   |
| **Containerization**        | Full stack dijalankan melalui Docker Compose untuk reproducibility   |
| **Environment Variables**   | Konfigurasi dan credential disimpan di `.env`, tidak di-hardcode     |

---

## Project Structure

```text
global-news-etl-pipeline/
│
├── dags/
│   └── news_etl_dag.py         # Definisi Airflow DAG & task orchestration
│
├── scripts/
│   ├── config.py               # Centralized configuration (dataclasses)
│   ├── extractor.py            # Extract: Integrasi dengan NewsAPI
│   ├── transformer.py          # Transform: Data cleaning menggunakan Pandas
│   ├── sentiment_analyzer.py   # Analisis sentimen menggunakan VADER
│   └── loader.py               # Load: PostgreSQL upsert menggunakan SQLAlchemy
│
├── sql/
│   ├── init.sql                # Membuat database saat pertama kali dijalankan
│   ├── create_tables.sql       # DDL: tabel news_articles, index, & etl_run_logs
│   └── queries.sql             # Kumpulan query untuk eksplorasi data
│
├── data/
│   ├── raw/                    # File JSON mentah dari NewsAPI (gitignored)
│   └── processed/              # File CSV hasil pembersihan & sentimen (gitignored)
│
├── logs/                       # Log task Airflow (gitignored)
├── photo/                      # Diagram arsitektur & screenshot hasil
│
├── docker-compose.yml          # Full stack: Airflow + PostgreSQL
├── requirements.txt            # Python dependencies
├── .env.example                # Template environment variables
├── .gitignore
└── README.md
```

---

## Getting Started

### Prerequisites

* Docker Desktop sudah terinstal dan berjalan
* Memiliki NewsAPI Key (free tier dapat digunakan di newsapi.org)
* Minimal tersedia RAM 4GB untuk Docker

### Step 1 — Clone the Repository

```bash
git clone https://github.com/<your-username>/global-news-etl-pipeline.git
cd global-news-etl-pipeline
```

### Step 2 — Configure Environment Variables

```bash
# Salin file environment contoh
cp .env.example .env
```

Edit file `.env` dan isi NewsAPI key Anda:

```env
NEWS_API_KEY=your_actual_api_key_here
```

### Step 3 — Set Airflow UID (Linux/macOS only)

```bash
echo "AIRFLOW_UID=$(id -u)" >> .env
```

> **Windows users**: Lewati langkah ini karena nilai default `50000` sudah dapat digunakan.

### Step 4 — Create Required Directories

```bash
mkdir -p data/raw data/processed logs
```

### Step 5 — Start All Services

```bash
docker compose up -d
```

Perintah ini akan menjalankan:

* `postgres` — PostgreSQL (port 5432)
* `airflow-init` — Database migration (berjalan sekali kemudian berhenti)
* `airflow-webserver` — UI pada http://localhost:8080
* `airflow-scheduler` — Membaca DAG dan menjalankan task

**Tunggu sekitar 2 menit hingga seluruh service berada dalam kondisi healthy.**

### Step 6 — Verify Services are Running

```bash
docker compose ps
```

Seluruh service seharusnya menampilkan status `healthy` atau `running`.

### Step 7 — Access Airflow UI

Buka `http://localhost:8080` dan login dengan akun default:

```text
Username: admin
Password: admin
```

### Step 8 — Enable and Trigger the DAG

1. Pada Airflow UI, cari `global_news_etl_pipeline`
2. Aktifkan DAG menggunakan toggle switch
3. Klik tombol **Play** -> **Trigger DAG** untuk menjalankannya secara langsung
4. Klik nama DAG untuk memantau eksekusi task secara real-time

---

## Stopping the Project

```bash
# Menghentikan seluruh container (data tetap tersimpan)
docker compose down

# Menghentikan dan menghapus seluruh data (full reset)
docker compose down -v
```

---

## Author

**Bagus Cipta Pratama**
