# 🌐 Global News ETL Pipeline

---

## 📋 Overview

Sebuah **ETL (Extract, Transform, Load) pipeline** otomatis yang dibangun menggunakan Apache Airflow untuk:

1. **Extract** artikel berita dari NewsAPI dengan topik: *technology, AI, cryptocurrency*
2. **Transform** data mentah melalui proses cleaning, deduplication, dan type normalization
3. **Analyze** sentimen setiap artikel menggunakan VADER NLP
4. **Load** hasil yang telah terstruktur ke PostgreSQL dan berjalan otomatis setiap satu jam

Project ini mendemonstrasikan konsep-konsep utama dalam Data Engineering, termasuk pipeline orchestration, data modeling, dan pembangunan workflow yang mendekati standar production.

---

## 🏗️ Architecture

<img src="photo/architecture.png" width="800">

---

## 🗂️ Project Structure

```text
global-news-etl-pipeline/
│
├── dags/
│   └── news_etl_dag.py         # Definisi Airflow DAG & task orchestration
│
├── scripts/
│   ├── extractor.py            # Extract: Integrasi dengan NewsAPI
│   ├── transformer.py          # Transform: Data cleaning menggunakan Pandas
│   ├── sentiment_analyzer.py   # Analisis sentimen menggunakan VADER
│   └── loader.py               # Load: PostgreSQL upsert menggunakan SQLAlchemy
│
├── sql/
│   ├── init.sql                # Membuat database saat pertama kali dijalankan
│   ├── create_tables.sql       # DDL: tabel news_articles & etl_run_logs
│   └── queries.sql             # Kumpulan query untuk eksplorasi data
│
├── data/
│   ├── raw/                    # File JSON mentah dari NewsAPI (gitignored)
│   └── processed/              # File CSV hasil pembersihan data (gitignored)
│
├── logs/                       # Log task Airflow (gitignored)
│
├── docker-compose.yml          # Full stack: Airflow + PostgreSQL
├── requirements.txt            # Python dependencies
├── .env.example                # Template environment variables
├── .gitignore
└── README.md
```

---

## ⚙️ Tech Stack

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

## 🚀 Getting Started

### Prerequisites

* Docker Desktop sudah terinstal dan berjalan
* Memiliki NewsAPI Key (free tier dapat digunakan dan proses registrasi hanya sekitar 30 detik)
* Minimal tersedia RAM 4GB untuk Docker

### Step 1 — Clone the Repository

```bash
git clone https://github.com/yourusername/global-news-etl-pipeline.git
cd global-news-etl-pipeline
```

### Step 2 — Configure Environment Variables

```bash
# Salin file environment contoh
cp .env.example .env

# Edit .env dan tambahkan NewsAPI key Anda
nano .env   # atau gunakan text editor lainnya
```

Ubah baris berikut pada file `.env`:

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

Buka:

```text
http://localhost:8080
```

Gunakan akun berikut:

```text
Username: admin
Password: admin
```

### Step 8 — Enable and Trigger the DAG

1. Pada Airflow UI, cari `global_news_etl_pipeline`
2. Aktifkan DAG menggunakan toggle switch
3. Klik tombol **▶ Play** → **Trigger DAG** untuk menjalankannya secara langsung
4. Klik nama DAG untuk memantau eksekusi task secara real-time

---

## 📊 Pipeline Walkthrough

### Task 1: `extract_news`

* Terhubung ke endpoint `/v2/everything` milik NewsAPI
* Mengambil hingga 20 artikel untuk setiap topik (technology, AI, cryptocurrency)
* Menyimpan raw JSON ke `data/raw/news_raw_YYYYMMDD_HHMMSS.json`
* Mengirim file path ke task berikutnya melalui **Airflow XCom**

### Task 2: `transform_news`

* Memuat raw JSON dari path yang diterima melalui XCom
* Melakukan flatten pada field bertingkat `source.name`
* Menghapus artikel yang tidak memiliki title atau URL
* Menghapus artikel duplikat berdasarkan URL
* Mengubah string `publishedAt` menjadi timezone-aware datetime
* Menyimpan hasil pembersihan data ke `data/processed/news_processed_*.csv`

### Task 3: `analyze_sentiment`

* Memuat processed CSV
* Menggunakan **VADER (Valence Aware Dictionary and sEntiment Reasoner)**
* Menganalisis gabungan teks title dan description
* Memberikan `sentiment_label`: `positive` / `neutral` / `negative`
* Memberikan `sentiment_score`: nilai float antara `-1.0` hingga `+1.0`
* Menyimpan CSV yang telah diperbarui kembali ke folder processed

### Task 4: `load_to_postgres`

* Terhubung ke PostgreSQL melalui SQLAlchemy
* Melakukan **upsert** menggunakan `INSERT ... ON CONFLICT (article_url) DO NOTHING`
* Menjadikan pipeline bersifat **idempotent**, sehingga aman dijalankan berulang kali tanpa menghasilkan data duplikat
* Menyimpan statistik akhir database

---

## 🗃️ Database Schema

```sql
TABLE news_articles (
    id              SERIAL PRIMARY KEY,
    title           TEXT NOT NULL,
    description     TEXT,
    source_name     VARCHAR(255),
    published_at    TIMESTAMP WITH TIME ZONE,
    topic           VARCHAR(100),          -- technology / AI / cryptocurrency
    article_url     TEXT UNIQUE,
    sentiment_label VARCHAR(20),           -- positive / neutral / negative
    sentiment_score FLOAT,                 -- -1.0 to +1.0
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);
```

---

## 🔍 Exploring the Data

Terhubung langsung ke PostgreSQL:

```bash
docker exec -it news_etl_postgres psql -U airflow -d news_db
```

Contoh query:

```sql
-- Artikel dengan sentimen positif tertinggi
SELECT title, source_name, sentiment_score
FROM news_articles
WHERE sentiment_label = 'positive'
ORDER BY sentiment_score DESC
LIMIT 5;

-- Distribusi sentimen berdasarkan topik
SELECT topic, sentiment_label, COUNT(*) as count
FROM news_articles
GROUP BY topic, sentiment_label
ORDER BY topic;

-- Sumber berita paling aktif
SELECT source_name, COUNT(*) as articles
FROM news_articles
GROUP BY source_name
ORDER BY articles DESC
LIMIT 10;
```

Lihat `sql/queries.sql` untuk kumpulan query lengkap.

---

## 📸 Screenshots

### Airflow DAG

<img src="photo/airflow_dag.png" width="800">

### Sentiment Records

<img src="photo/records.png" width="800">

---

## 🛑 Stopping the Project

```bash
# Menghentikan seluruh container (data tetap tersimpan)
docker compose down

# Menghentikan dan menghapus seluruh data (full reset)
docker compose down -v
```

---

## 🧠 Key Concepts Demonstrated

| Concept                     | Implementation                                                       |
| --------------------------- | -------------------------------------------------------------------- |
| **ETL Pattern**             | Extract → Transform → Load sebagai langkah yang terpisah dan modular |
| **Orchestration**           | Apache Airflow DAG dengan scheduled hourly runs                      |
| **XCom**                    | Pertukaran data antar task melalui mekanisme Airflow XCom            |
| **Idempotency**             | `ON CONFLICT DO NOTHING` mencegah duplicate inserts                  |
| **Data Lake**               | Raw JSON selalu disimpan sebelum proses transformasi                 |
| **Schema Enforcement**      | Pemilihan kolom dan konversi tipe data secara eksplisit              |
| **NLP Feature Engineering** | Menambahkan kolom sentimen ke structured data                        |
| **Containerization**        | Full stack dijalankan melalui Docker Compose untuk reproducibility   |
| **Environment Variables**   | Secret disimpan di `.env` dan tidak di-hardcode                      |

---

## 🔮 Potential Improvements

* [ ] Menambahkan **dbt** untuk data transformations dan testing
* [ ] Menambahkan **Great Expectations** untuk data quality validation
* [ ] Mengekspor metrics ke dashboard **Grafana**
* [ ] Menambahkan **Slack notifications** ketika pipeline gagal
* [ ] Menyimpan processed data ke **S3/GCS** sebagai Data Lake
* [ ] Menambahkan **CI/CD** menggunakan GitHub Actions untuk validasi DAG
* [ ] Mengimplementasikan **incremental loading** menggunakan watermark timestamps

---

## 👤 Author

**Bagus Cipta Pratama**

---

*Built as a portfolio project to demonstrate Data Engineering fundamentals.*
