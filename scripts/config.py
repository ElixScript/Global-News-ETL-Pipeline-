"""
config.py
=========
Centralized configuration untuk Global News ETL Pipeline.

Best practice: Simpan semua konfigurasi di satu tempat.
Script lain cukup import dari sini, tidak perlu ulang-ulang
baca environment variable.

Pola ini disebut "Configuration as Code".
"""

import os
from dataclasses import dataclass


@dataclass
class DatabaseConfig:
    """Konfigurasi koneksi PostgreSQL."""
    host    : str = os.getenv('POSTGRES_HOST', 'postgres')
    port    : str = os.getenv('POSTGRES_PORT', '5432')
    db      : str = os.getenv('POSTGRES_DB', 'news_db')
    user    : str = os.getenv('POSTGRES_USER', 'airflow')
    password: str = os.getenv('POSTGRES_PASSWORD', 'airflow')

    @property
    def connection_string(self) -> str:
        """SQLAlchemy connection string."""
        return (
            f"postgresql+psycopg2://"
            f"{self.user}:{self.password}@"
            f"{self.host}:{self.port}/{self.db}"
        )


@dataclass
class NewsAPIConfig:
    """Konfigurasi NewsAPI."""
    api_key  : str = os.getenv('NEWS_API_KEY', '')
    base_url : str = "https://newsapi.org/v2/everything"
    language : str = os.getenv('NEWS_LANGUAGE', 'en')
    page_size: int = int(os.getenv('NEWS_PAGE_SIZE', '20'))
    topics   : list = None

    def __post_init__(self):
        topics_str = os.getenv('NEWS_TOPICS', 'technology,artificial intelligence,cryptocurrency')
        self.topics = [t.strip() for t in topics_str.split(',') if t.strip()]


@dataclass
class PathConfig:
    """Konfigurasi path untuk menyimpan data."""
    raw_data_path      : str = os.getenv('RAW_DATA_PATH', '/opt/airflow/data/raw')
    processed_data_path: str = os.getenv('PROCESSED_DATA_PATH', '/opt/airflow/data/processed')


@dataclass
class SentimentConfig:
    """Konfigurasi threshold untuk sentiment analysis."""
    positive_threshold: float = 0.05
    negative_threshold: float = -0.05


# Singleton instances - import dan langsung pakai
db_config        = DatabaseConfig()
newsapi_config   = NewsAPIConfig()
path_config      = PathConfig()
sentiment_config = SentimentConfig()
