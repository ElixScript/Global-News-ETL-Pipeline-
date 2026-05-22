"""
transformer.py
==============
Script untuk melakukan transformasi dan pembersihan (Transform) data.

Tanggung jawab:
- Baca raw data dari file JSON
- Pilih kolom yang relevan
- Hapus duplikat
- Handle nilai null
- Standarisasi format tanggal
- Simpan hasil ke folder data/processed/

Konsep Data Engineering yang dipelajari:
- Data cleaning & wrangling dengan Pandas
- Schema enforcement
- Handling missing values
- Data type conversion
- Deduplication
"""

import os
import json
import logging
import pandas as pd
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Dict

# ============================================================
# SETUP LOGGING
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger('transformer')


# ============================================================
# KONFIGURASI
# ============================================================
PROCESSED_DATA_PATH = os.getenv('PROCESSED_DATA_PATH', '/opt/airflow/data/processed')

# Kolom yang kita butuhkan dari raw data NewsAPI
REQUIRED_COLUMNS = [
    'title',
    'description',
    'source_name',   # Diambil dari nested: source.name
    'published_at',
    'topic',
    'article_url'
]


def load_raw_data(raw_filepath: str) -> List[Dict]:
    """
    Membaca file JSON raw data dari disk.

    Parameter:
        raw_filepath : Path lengkap ke file JSON

    Return:
        List of dict (raw articles)
    """
    logger.info(f"Loading raw data from: {raw_filepath}")

    filepath = Path(raw_filepath)

    if not filepath.exists():
        raise FileNotFoundError(f"Raw data file not found: {raw_filepath}")

    with open(filepath, 'r', encoding='utf-8') as f:
        articles = json.load(f)

    logger.info(f"Loaded {len(articles)} raw articles")
    return articles


def flatten_article(article: dict) -> dict:
    """
    Meratakan (flatten) struktur nested JSON menjadi flat dict.

    NewsAPI mengembalikan data dalam format nested:
    {
        "source": {"id": null, "name": "TechCrunch"},  <-- nested!
        "title": "...",
        ...
    }

    Kita perlu meratakan ini menjadi:
    {
        "source_name": "TechCrunch",
        "title": "...",
        ...
    }

    Parameter:
        article : Dict satu artikel dari NewsAPI

    Return:
        Dict yang sudah diratakan
    """
    return {
        'title'       : article.get('title'),
        'description' : article.get('description'),
        'source_name' : article.get('source', {}).get('name'),  # Ambil dari nested
        'published_at': article.get('publishedAt'),
        'topic'       : article.get('_topic', 'unknown'),
        'article_url' : article.get('url')
    }


def clean_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """
    Melakukan serangkaian proses cleaning pada DataFrame.

    Langkah-langkah cleaning:
    1. Handle nilai null/missing
    2. Remove duplikat
    3. Convert tipe data
    4. Trim whitespace
    5. Filter artikel tidak valid

    Parameter:
        df : DataFrame yang belum dibersihkan

    Return:
        DataFrame yang sudah bersih
    """
    initial_count = len(df)
    logger.info(f"Starting data cleaning. Initial row count: {initial_count}")

    # ----------------------------------------------------------
    # STEP 1: Hapus baris yang title-nya null/kosong
    # Title adalah field paling penting - tanpa title, artikel
    # tidak berguna untuk analisis
    # ----------------------------------------------------------
    df = df.dropna(subset=['title'])
    df = df[df['title'].str.strip() != '']
    logger.info(f"After removing null/empty titles: {len(df)} rows")

    # ----------------------------------------------------------
    # STEP 2: Hapus duplikat berdasarkan URL artikel
    # URL adalah identifier unik setiap artikel
    # ----------------------------------------------------------
    before_dedup = len(df)
    df = df.drop_duplicates(subset=['article_url'], keep='first')
    logger.info(f"Removed {before_dedup - len(df)} duplicate articles")

    # ----------------------------------------------------------
    # STEP 3: Hapus artikel dengan URL null
    # Artikel tanpa URL tidak bisa diverifikasi
    # ----------------------------------------------------------
    df = df.dropna(subset=['article_url'])
    logger.info(f"After removing null URLs: {len(df)} rows")

    # ----------------------------------------------------------
    # STEP 4: Isi nilai null dengan string default
    # Agar tidak error saat diproses selanjutnya
    # ----------------------------------------------------------
    df['description'] = df['description'].fillna('No description available')
    df['source_name'] = df['source_name'].fillna('Unknown Source')

    # ----------------------------------------------------------
    # STEP 5: Trim whitespace dari semua kolom string
    # ----------------------------------------------------------
    string_columns = ['title', 'description', 'source_name', 'topic']
    for col in string_columns:
        df[col] = df[col].str.strip()

    # ----------------------------------------------------------
    # STEP 6: Convert published_at ke format datetime yang standar
    # Input: "2024-01-15T10:30:00Z" (string ISO 8601 dari API)
    # Output: pandas Timestamp dengan timezone UTC
    # ----------------------------------------------------------
    df['published_at'] = pd.to_datetime(
        df['published_at'],
        utc=True,           # Pastikan timezone-aware (UTC)
        errors='coerce'     # Set ke NaT jika format tidak valid
    )

    # Hapus baris dengan tanggal tidak valid
    invalid_dates = df['published_at'].isna().sum()
    if invalid_dates > 0:
        logger.warning(f"Found {invalid_dates} articles with invalid dates, removing them")
        df = df.dropna(subset=['published_at'])

    # ----------------------------------------------------------
    # STEP 7: Filter artikel yang terlalu pendek (mungkin error)
    # Judul kurang dari 10 karakter kemungkinan data kotor
    # ----------------------------------------------------------
    df = df[df['title'].str.len() >= 10]

    # ----------------------------------------------------------
    # STEP 8: Reset index setelah semua filter
    # Agar index mulai dari 0 kembali (bukan index yang loncat-loncat)
    # ----------------------------------------------------------
    df = df.reset_index(drop=True)

    final_count = len(df)
    logger.info(f"Data cleaning complete. {initial_count} → {final_count} rows "
                f"({initial_count - final_count} removed)")

    return df


def save_processed_data(df: pd.DataFrame, run_timestamp: str) -> str:
    """
    Menyimpan data yang sudah bersih ke file CSV/Parquet.

    Kita simpan sebagai CSV agar mudah dibaca,
    dan juga sebagai Parquet untuk efisiensi (format columnar).

    Parameter:
        df            : DataFrame yang sudah dibersihkan
        run_timestamp : Timestamp untuk nama file

    Return:
        Path file yang disimpan
    """
    processed_path = Path(PROCESSED_DATA_PATH)
    processed_path.mkdir(parents=True, exist_ok=True)

    # Simpan sebagai CSV (untuk debugging & preview)
    csv_filename = f"news_processed_{run_timestamp}.csv"
    csv_filepath = processed_path / csv_filename
    df.to_csv(csv_filepath, index=False, encoding='utf-8')
    logger.info(f"Processed data saved as CSV: {csv_filepath}")

    return str(csv_filepath)


def run_transformation(raw_filepath: str, **context) -> str:
    """
    Fungsi utama transformasi yang dipanggil oleh Airflow.

    Parameter:
        raw_filepath : Path ke file raw JSON (dari XCom task sebelumnya)

    Return:
        Path file processed CSV (untuk di-pass ke task berikutnya)
    """
    logger.info("=" * 60)
    logger.info("Starting TRANSFORMATION phase")
    logger.info("=" * 60)

    # 1. Load raw data
    raw_articles = load_raw_data(raw_filepath)

    if not raw_articles:
        logger.warning("No raw articles to transform!")
        # Buat DataFrame kosong dengan schema yang benar
        df = pd.DataFrame(columns=REQUIRED_COLUMNS)
    else:
        # 2. Flatten nested JSON ke flat dict
        logger.info("Flattening nested JSON structure...")
        flattened = [flatten_article(article) for article in raw_articles]

        # 3. Buat DataFrame dari list of dict
        df = pd.DataFrame(flattened)
        logger.info(f"Created DataFrame with shape: {df.shape}")

        # 4. Cleaning
        df = clean_dataframe(df)

    # 5. Tampilkan statistik
    logger.info("\n📊 Data Summary:")
    logger.info(f"  Total articles: {len(df)}")
    if len(df) > 0:
        logger.info(f"  Topics breakdown:\n{df['topic'].value_counts().to_string()}")
        logger.info(f"  Date range: {df['published_at'].min()} to {df['published_at'].max()}")
        logger.info(f"  Sources count: {df['source_name'].nunique()} unique sources")

    # 6. Generate timestamp
    run_timestamp = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')

    # 7. Simpan processed data
    processed_filepath = save_processed_data(df, run_timestamp)

    logger.info("TRANSFORMATION phase completed successfully!")
    return processed_filepath


# ============================================================
# TESTING
# ============================================================
if __name__ == '__main__':
    import sys

    if len(sys.argv) < 2:
        print("Usage: python transformer.py <path_to_raw_json>")
        print("Example: python transformer.py data/raw/news_raw_20240115_103000.json")
        sys.exit(1)

    raw_file = sys.argv[1]
    result = run_transformation(raw_file)
    print(f"\n✅ Transformation complete! Saved to: {result}")
