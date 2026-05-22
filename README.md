# 🌐 Global News ETL Pipeline

> **Portfolio Project** · Data Engineering · Apache Airflow · Python · PostgreSQL

[![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)](https://python.org)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8.1-017CEE?logo=apacheairflow)](https://airflow.apache.org)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?logo=postgresql)](https://postgresql.org)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)](https://docker.com)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)

---

## 📋 Overview

An automated **ETL (Extract, Transform, Load) pipeline** built with Apache Airflow that:

1. **Extracts** news articles from [NewsAPI](https://newsapi.org) on topics: *technology, AI, cryptocurrency*
2. **Transforms** raw data — cleaning, deduplication, type normalization
3. **Analyzes** sentiment of each article using VADER NLP
4. **Loads** structured results into PostgreSQL, running every hour automatically

This project demonstrates core Data Engineering concepts including pipeline orchestration, data modeling, and building production-grade workflows.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    APACHE AIRFLOW (Orchestrator)                 │
│                                                                  │
│  ┌───────────┐   ┌──────────────┐   ┌────────────────────────┐  │
│  │  Extract  │──▶│  Transform   │──▶│   Sentiment Analysis   │  │
│  │           │   │              │   │                        │  │
│  │ NewsAPI   │   │  - Clean     │   │  VADER NLP             │  │
│  │    ↓      │   │  - Dedupe    │   │  + positive/neutral    │  │
│  │ raw JSON  │   │  - Nulls     │   │  + negative labels     │  │
│  └───────────┘   └──────────────┘   └───────────┬────────────┘  │
│                                                  │               │
│                                    ┌─────────────▼────────────┐  │
│                                    │         Load             │  │
│                                    │   PostgreSQL Upsert      │  │
│                                    │   news_articles table    │  │
│                                    └──────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘

Schedule: Every hour  |  Runs in Docker Compose
```

---

## 🗂️ Project Structure

```
global-news-etl-pipeline/
│
├── dags/
│   └── news_etl_dag.py         # Airflow DAG definition & task orchestration
│
├── scripts/
│   ├── extractor.py            # Extract: NewsAPI integration
│   ├── transformer.py          # Transform: Data cleaning with Pandas
│   ├── sentiment_analyzer.py   # VADER sentiment analysis
│   └── loader.py               # Load: PostgreSQL upsert with SQLAlchemy
│
├── sql/
│   ├── init.sql                # Create databases on first run
│   ├── create_tables.sql       # DDL: news_articles & etl_run_logs tables
│   └── queries.sql             # Useful SQL queries for data exploration
│
├── data/
│   ├── raw/                    # Raw JSON files from NewsAPI (gitignored)
│   └── processed/              # Cleaned CSV files (gitignored)
│
├── logs/                       # Airflow task logs (gitignored)
│
├── docker-compose.yml          # Full stack: Airflow + PostgreSQL
├── requirements.txt            # Python dependencies
├── .env.example                # Template for environment variables
├── .gitignore
└── README.md
```

---

## ⚙️ Tech Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Orchestration | Apache Airflow 2.8 | Schedule & monitor the ETL pipeline |
| Language | Python 3.11 | All pipeline scripts |
| Data Processing | Pandas | Data cleaning & transformation |
| NLP | VADER Sentiment | Sentiment scoring for news text |
| Database | PostgreSQL 15 | Store processed news articles |
| DB Connector | SQLAlchemy + psycopg2 | Python ↔ PostgreSQL interface |
| Containerization | Docker Compose | Run all services with one command |
| Data Source | NewsAPI | Free news articles API |

---

## 🚀 Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- [NewsAPI Key](https://newsapi.org/register) (free tier works, takes 30 seconds to register)
- 4GB+ RAM available for Docker

### Step 1 — Clone the Repository

```bash
git clone https://github.com/yourusername/global-news-etl-pipeline.git
cd global-news-etl-pipeline
```

### Step 2 — Configure Environment Variables

```bash
# Copy the example env file
cp .env.example .env

# Edit .env and add your NewsAPI key
nano .env   # or use any text editor
```

Update this line in `.env`:
```
NEWS_API_KEY=your_actual_api_key_here
```

### Step 3 — Set Airflow UID (Linux/macOS only)

```bash
echo "AIRFLOW_UID=$(id -u)" >> .env
```

> **Windows users**: Skip this step, the default value `50000` works fine.

### Step 4 — Create Required Directories

```bash
mkdir -p data/raw data/processed logs
```

### Step 5 — Start All Services

```bash
docker compose up -d
```

This will start:
- `postgres` — PostgreSQL (port 5432)
- `airflow-init` — Database migration (runs once then exits)
- `airflow-webserver` — UI at [http://localhost:8080](http://localhost:8080)
- `airflow-scheduler` — Reads DAGs and triggers tasks

**Wait ~2 minutes for all services to be healthy.**

### Step 6 — Verify Services are Running

```bash
docker compose ps
```

All services should show `healthy` or `running`.

### Step 7 — Access Airflow UI

Open [http://localhost:8080](http://localhost:8080) in your browser.

```
Username: admin
Password: admin
```

### Step 8 — Enable and Trigger the DAG

1. In the Airflow UI, find `global_news_etl_pipeline`
2. Toggle the switch to **enable** it
3. Click the **▶ Play** button → **Trigger DAG** to run it immediately
4. Click on the DAG name to watch task execution in real-time

---

## 📊 Pipeline Walkthrough

### Task 1: `extract_news`
- Connects to NewsAPI's `/v2/everything` endpoint
- Fetches up to 20 articles per topic (technology, AI, cryptocurrency)
- Saves raw JSON to `data/raw/news_raw_YYYYMMDD_HHMMSS.json`
- Passes file path to next task via **Airflow XCom**

### Task 2: `transform_news`
- Loads raw JSON from path received via XCom
- Flattens nested `source.name` field
- Drops articles with missing titles or URLs
- Removes duplicate articles (by URL)
- Converts `publishedAt` string → timezone-aware datetime
- Saves cleaned data to `data/processed/news_processed_*.csv`

### Task 3: `analyze_sentiment`
- Loads processed CSV
- Uses **VADER** (Valence Aware Dictionary and sEntiment Reasoner)
- Analyzes combined title + description text
- Assigns `sentiment_label`: `positive` / `neutral` / `negative`
- Assigns `sentiment_score`: float between `-1.0` and `+1.0`
- Saves updated CSV back to processed folder

### Task 4: `load_to_postgres`
- Connects to PostgreSQL via SQLAlchemy
- Performs **upsert** using `INSERT ... ON CONFLICT (article_url) DO NOTHING`
- This makes the pipeline **idempotent** — safe to re-run without duplicates
- Logs final database statistics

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

Connect to PostgreSQL directly:

```bash
docker exec -it news_etl_postgres psql -U airflow -d news_db
```

Sample queries:

```sql
-- Articles with highest positive sentiment
SELECT title, source_name, sentiment_score
FROM news_articles
WHERE sentiment_label = 'positive'
ORDER BY sentiment_score DESC
LIMIT 5;

-- Sentiment breakdown by topic
SELECT topic, sentiment_label, COUNT(*) as count
FROM news_articles
GROUP BY topic, sentiment_label
ORDER BY topic;

-- Most active news sources
SELECT source_name, COUNT(*) as articles
FROM news_articles
GROUP BY source_name
ORDER BY articles DESC
LIMIT 10;
```

See [`sql/queries.sql`](sql/queries.sql) for the full query library.

---

## 📸 Screenshots

| Airflow DAG Graph | Database Records |
|:-:|:-:|
| *DAG graph view showing task dependencies* | *PostgreSQL table with sentiment scores* |

---

## 🛑 Stopping the Project

```bash
# Stop all containers (keeps data)
docker compose down

# Stop and delete all data (full reset)
docker compose down -v
```

---

## 🧠 Key Concepts Demonstrated

| Concept | Implementation |
|---------|---------------|
| **ETL Pattern** | Extract → Transform → Load as separate, modular steps |
| **Orchestration** | Apache Airflow DAG with scheduled hourly runs |
| **XCom** | Task-to-task data passing via Airflow's XCom mechanism |
| **Idempotency** | `ON CONFLICT DO NOTHING` prevents duplicate inserts |
| **Data Lake** | Raw JSON always stored before transformation |
| **Schema Enforcement** | Explicit column selection and type conversion |
| **NLP Feature Engineering** | Adding sentiment columns to structured data |
| **Containerization** | Full stack in Docker Compose for reproducibility |
| **Environment Variables** | Secrets in `.env`, never hardcoded |

---

## 🔮 Potential Improvements

- [ ] Add **dbt** for data transformations and tests
- [ ] Add **Great Expectations** for data quality validation
- [ ] Export metrics to **Grafana** dashboard
- [ ] Add **Slack notifications** on pipeline failure
- [ ] Store processed data in **S3/GCS** as Data Lake
- [ ] Add **CI/CD** with GitHub Actions for DAG validation
- [ ] Implement **incremental loading** with watermark timestamps

---

## 📚 Learning Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [NewsAPI Documentation](https://newsapi.org/docs)
- [VADER Sentiment Analysis Paper](http://comp.social.gatech.edu/papers/icwsm14.vader.hutto.pdf)
- [SQLAlchemy Documentation](https://docs.sqlalchemy.org)
- [Fundamentals of Data Engineering (Book)](https://www.oreilly.com/library/view/fundamentals-of-data/9781098108298/)

---

## 👤 Author

**Your Name**
- GitHub: [@yourusername](https://github.com/yourusername)
- LinkedIn: [yourprofile](https://linkedin.com/in/yourprofile)

---

## 📄 License

This project is open source under the [MIT License](LICENSE).

---

*Built as a portfolio project to demonstrate Data Engineering fundamentals.*
