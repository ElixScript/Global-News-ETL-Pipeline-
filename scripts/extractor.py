"""
extractor.py
============
Script untuk mengambil (Extract) data berita dari NewsAPI.

Tanggung jawab:
- Terhubung ke NewsAPI
- Ambil berita berdasarkan topik (technology, AI, cryptocurrency)
- Simpan raw data sebagai JSON ke folder data/raw/

Konsep Data Engineering yang dipelajari:
- API integration
- Rate limiting handling
- Raw data storage (Data Lake pattern)
- Error handling & logging
"""

import os
import json
import logging
import requests
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Dict

# ============================================================
# SETUP LOGGING
# Logging membantu kita memantau pipeline berjalan atau error
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger('extractor')


# ============================================================
# KONFIGURASI
# Semua nilai diambil dari environment variables
# ============================================================
NEWS_API_KEY     = os.getenv('NEWS_API_KEY', '')
RAW_DATA_PATH    = os.getenv('RAW_DATA_PATH', '/opt/airflow/data/raw')
NEWS_TOPICS      = os.getenv('NEWS_TOPICS', 'technology,artificial intelligence,cryptocurrency')
NEWS_PAGE_SIZE   = int(os.getenv('NEWS_PAGE_SIZE', '20'))
NEWS_LANGUAGE    = os.getenv('NEWS_LANGUAGE', 'en')

# Base URL NewsAPI
NEWSAPI_BASE_URL = "https://newsapi.org/v2/everything"


def fetch_news_by_topic(topic: str, api_key: str, page_size: int = 20) -> List[Dict]:
    """
    Mengambil berita dari NewsAPI untuk satu topik.

    Parameter:
        topic     : Kata kunci pencarian (contoh: "technology")
        api_key   : API key dari NewsAPI
        page_size : Jumlah artikel yang diambil (max 100 untuk free tier)

    Return:
        List of dict, setiap dict adalah satu artikel berita
    """
    logger.info(f"Fetching news for topic: '{topic}'")

    # Parameter untuk API request
    params = {
        'q'        : topic,           # Query pencarian
        'language' : NEWS_LANGUAGE,   # Bahasa artikel
        'pageSize' : page_size,       # Jumlah artikel
        'sortBy'   : 'publishedAt',   # Urutkan dari terbaru
        'apiKey'   : api_key
    }

    try:
        # Kirim request ke NewsAPI
        response = requests.get(
            NEWSAPI_BASE_URL,
            params=params,
            timeout=30  # Timeout 30 detik agar tidak hang selamanya
        )

        # Raise exception jika status code bukan 200
        response.raise_for_status()

        data = response.json()

        # Periksa status dari NewsAPI
        if data.get('status') != 'ok':
            logger.error(f"NewsAPI returned error: {data.get('message', 'Unknown error')}")
            return []

        articles = data.get('articles', [])
        logger.info(f"Successfully fetched {len(articles)} articles for topic: '{topic}'")

        # Tambahkan metadata topik ke setiap artikel
        for article in articles:
            article['_topic'] = topic  # Kita tambahkan field custom
            article['_fetched_at'] = datetime.now(timezone.utc).isoformat()

        return articles

    except requests.exceptions.Timeout:
        logger.error(f"Request timeout for topic: '{topic}'")
        return []

    except requests.exceptions.ConnectionError:
        logger.error(f"Connection error while fetching topic: '{topic}'")
        return []

    except requests.exceptions.HTTPError as e:
        logger.error(f"HTTP error for topic '{topic}': {str(e)}")
        return []

    except Exception as e:
        logger.error(f"Unexpected error for topic '{topic}': {str(e)}")
        return []


def save_raw_data(articles: List[Dict], run_timestamp: str) -> str:
    """
    Menyimpan data mentah (raw) ke file JSON.

    Ini adalah pola 'Data Lake' - selalu simpan data asli
    sebelum diproses, agar bisa di-replay jika pipeline gagal.

    Parameter:
        articles      : List artikel yang akan disimpan
        run_timestamp : Timestamp untuk nama file

    Return:
        Path file yang disimpan
    """
    # Buat folder jika belum ada
    raw_path = Path(RAW_DATA_PATH)
    raw_path.mkdir(parents=True, exist_ok=True)

    # Nama file berdasarkan timestamp agar tidak overwrite
    filename = f"news_raw_{run_timestamp}.json"
    filepath = raw_path / filename

    # Simpan sebagai JSON yang mudah dibaca (indent=2)
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(articles, f, ensure_ascii=False, indent=2)

    logger.info(f"Raw data saved to: {filepath} ({len(articles)} articles)")
    return str(filepath)


def run_extraction(**context) -> str:
    """
    Fungsi utama extraction yang dipanggil oleh Airflow.

    Ini adalah entry point yang akan digunakan oleh DAG.
    Menggunakan **context untuk menerima Airflow context variables.

    Return:
        Path file raw data yang disimpan (untuk di-pass ke task berikutnya)
    """
    logger.info("=" * 60)
    logger.info("Starting EXTRACTION phase")
    logger.info("=" * 60)

    # Validasi API key
    if not NEWS_API_KEY:
        raise ValueError(
            "NEWS_API_KEY environment variable is not set! "
            "Daftar di https://newsapi.org dan tambahkan ke .env"
        )

    # Generate timestamp untuk nama file
    run_timestamp = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')

    # Ambil list topik dari environment variable
    topics = [t.strip() for t in NEWS_TOPICS.split(',') if t.strip()]
    logger.info(f"Topics to fetch: {topics}")

    # Kumpulkan semua artikel dari semua topik
    all_articles = []
    for topic in topics:
        articles = fetch_news_by_topic(
            topic=topic,
            api_key=NEWS_API_KEY,
            page_size=NEWS_PAGE_SIZE
        )
        all_articles.extend(articles)

    logger.info(f"Total articles fetched: {len(all_articles)}")

    if not all_articles:
        logger.warning("No articles fetched! Check your API key or network connection.")
        # Return path kosong daripada raise error, agar pipeline tidak crash
        empty_file = save_raw_data([], run_timestamp)
        return empty_file

    # Simpan raw data
    raw_filepath = save_raw_data(all_articles, run_timestamp)

    logger.info("EXTRACTION phase completed successfully!")

    # XCom: Kirim path file ke task berikutnya melalui Airflow
    # Task transform_news akan membaca path ini
    return raw_filepath


# ============================================================
# TESTING: Jalankan script ini langsung untuk testing
# python scripts/extractor.py
# ============================================================
if __name__ == '__main__':
    print("\n🚀 Running extractor in standalone mode for testing...")
    print("Make sure NEWS_API_KEY is set in your environment\n")

    result = run_extraction()
    print(f"\n✅ Extraction complete! File saved to: {result}")
