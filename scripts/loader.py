"""
loader.py
=========
Script untuk memuat (Load) data ke PostgreSQL.

Tanggung jawab:
- Baca data yang sudah diproses dan di-analisis dari CSV
- Koneksi ke PostgreSQL
- Insert data ke tabel news_articles
- Handle duplikat dengan upsert (INSERT ... ON CONFLICT DO NOTHING)
- Catat jumlah record yang berhasil dimasukkan

Konsep Data Engineering yang dipelajari:
- Database connectivity dengan SQLAlchemy
- Upsert pattern (idempotent loading)
- Batch insert untuk performa
- Connection pooling
- Transaction management
"""

import os
import logging
import pandas as pd
from datetime import datetime, timezone
from pathlib import Path

# SQLAlchemy: Python ORM/DB toolkit yang umum dipakai
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

# ============================================================
# SETUP LOGGING
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger('loader')


# ============================================================
# KONFIGURASI
# ============================================================
POSTGRES_HOST     = os.getenv('POSTGRES_HOST', 'postgres')
POSTGRES_PORT     = os.getenv('POSTGRES_PORT', '5432')
POSTGRES_DB       = os.getenv('POSTGRES_DB', 'news_db')
POSTGRES_USER     = os.getenv('POSTGRES_USER', 'airflow')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'airflow')

# Nama tabel target di PostgreSQL
TARGET_TABLE = 'news_articles'

# Ukuran batch saat insert (insert 100 baris sekaligus)
# Lebih efisien daripada insert satu per satu
BATCH_SIZE = 100


def get_db_engine():
    """
    Membuat koneksi engine ke PostgreSQL menggunakan SQLAlchemy.

    Connection string format:
    postgresql+psycopg2://user:password@host:port/database

    - postgresql+psycopg2 : Driver yang digunakan (psycopg2)
    - pool_pre_ping=True  : Test koneksi sebelum digunakan
    - pool_recycle=3600   : Refresh koneksi setiap 1 jam

    Return:
        SQLAlchemy Engine object
    """
    connection_string = (
        f"postgresql+psycopg2://"
        f"{POSTGRES_USER}:{POSTGRES_PASSWORD}@"
        f"{POSTGRES_HOST}:{POSTGRES_PORT}/"
        f"{POSTGRES_DB}"
    )

    logger.info(f"Connecting to PostgreSQL: {POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}")

    try:
        engine = create_engine(
            connection_string,
            pool_pre_ping=True,    # Cek koneksi aktif sebelum query
            pool_recycle=3600,     # Recycle koneksi setiap 1 jam
            echo=False             # Set True untuk lihat SQL query yang dieksekusi
        )

        # Test koneksi
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))

        logger.info("Database connection successful!")
        return engine

    except SQLAlchemyError as e:
        logger.error(f"Failed to connect to database: {str(e)}")
        raise


def prepare_dataframe_for_insert(df: pd.DataFrame) -> pd.DataFrame:
    """
    Menyiapkan DataFrame agar sesuai dengan schema tabel PostgreSQL.

    Proses:
    1. Rename kolom jika perlu
    2. Pilih hanya kolom yang ada di tabel
    3. Convert tipe data
    4. Tambahkan created_at timestamp

    Parameter:
        df : DataFrame dari file processed CSV

    Return:
        DataFrame yang siap di-insert ke PostgreSQL
    """
    logger.info("Preparing DataFrame for database insert...")

    # Mapping dari nama kolom DataFrame ke nama kolom di database
    # Format: {'nama_di_csv': 'nama_di_database'}
    column_mapping = {
        'title'          : 'title',
        'description'    : 'description',
        'source_name'    : 'source_name',
        'published_at'   : 'published_at',
        'topic'          : 'topic',
        'article_url'    : 'article_url',
        'sentiment_label': 'sentiment_label',
        'sentiment_score': 'sentiment_score',
    }

    # Pilih dan rename kolom
    available_cols = [col for col in column_mapping.keys() if col in df.columns]
    df_insert = df[available_cols].rename(columns=column_mapping)

    # Convert published_at ke datetime jika masih string
    if 'published_at' in df_insert.columns:
        df_insert['published_at'] = pd.to_datetime(
            df_insert['published_at'],
            utc=True,
            errors='coerce'
        )

    # Tambahkan timestamp kapan record ini dibuat
    df_insert['created_at'] = datetime.now(timezone.utc)

    # Konversi sentiment_score ke float (pastikan tidak ada NaN)
    if 'sentiment_score' in df_insert.columns:
        df_insert['sentiment_score'] = pd.to_numeric(
            df_insert['sentiment_score'],
            errors='coerce'
        ).fillna(0.0)

    logger.info(f"DataFrame prepared: {len(df_insert)} rows, columns: {list(df_insert.columns)}")
    return df_insert


def upsert_to_postgres(df: pd.DataFrame, engine) -> int:
    """
    Melakukan upsert (Insert + Update On Conflict) ke PostgreSQL.

    Kita menggunakan pendekatan:
    INSERT ... ON CONFLICT (article_url) DO NOTHING

    Artinya:
    - Jika artikel belum ada (berdasarkan URL) → INSERT
    - Jika artikel sudah ada → SKIP (DO NOTHING)

    Ini disebut pola IDEMPOTENT: menjalankan pipeline berkali-kali
    tidak akan menghasilkan duplikat data.

    Parameter:
        df     : DataFrame yang akan di-insert
        engine : SQLAlchemy engine

    Return:
        Jumlah record yang berhasil diinsert
    """
    if len(df) == 0:
        logger.warning("No data to insert!")
        return 0

    total_inserted = 0

    # Insert dalam batch untuk performa yang lebih baik
    for i in range(0, len(df), BATCH_SIZE):
        batch = df.iloc[i:i + BATCH_SIZE]

        try:
            with engine.begin() as conn:  # begin() otomatis commit/rollback
                # Untuk setiap baris, buat INSERT dengan ON CONFLICT
                for _, row in batch.iterrows():
                    insert_sql = text("""
                        INSERT INTO news_articles (
                            title, description, source_name, published_at,
                            topic, article_url, sentiment_label, sentiment_score, created_at
                        ) VALUES (
                            :title, :description, :source_name, :published_at,
                            :topic, :article_url, :sentiment_label, :sentiment_score, :created_at
                        )
                        ON CONFLICT (article_url) DO NOTHING
                    """)

                    conn.execute(insert_sql, {
                        'title'          : row.get('title'),
                        'description'    : row.get('description'),
                        'source_name'    : row.get('source_name'),
                        'published_at'   : row.get('published_at'),
                        'topic'          : row.get('topic'),
                        'article_url'    : row.get('article_url'),
                        'sentiment_label': row.get('sentiment_label'),
                        'sentiment_score': float(row.get('sentiment_score', 0)),
                        'created_at'     : row.get('created_at')
                    })

                total_inserted += len(batch)
                logger.info(
                    f"Batch {i // BATCH_SIZE + 1}: Inserted {len(batch)} rows "
                    f"(total: {total_inserted}/{len(df)})"
                )

        except SQLAlchemyError as e:
            logger.error(f"Database error in batch {i // BATCH_SIZE + 1}: {str(e)}")
            raise

    return total_inserted


def get_table_stats(engine) -> dict:
    """
    Mengambil statistik tabel untuk monitoring.

    Return:
        Dict berisi statistik tabel
    """
    try:
        with engine.connect() as conn:
            result = conn.execute(text("""
                SELECT
                    COUNT(*) as total_records,
                    COUNT(DISTINCT source_name) as unique_sources,
                    MIN(published_at) as oldest_article,
                    MAX(published_at) as newest_article,
                    SUM(CASE WHEN sentiment_label = 'positive' THEN 1 ELSE 0 END) as positive_count,
                    SUM(CASE WHEN sentiment_label = 'neutral' THEN 1 ELSE 0 END) as neutral_count,
                    SUM(CASE WHEN sentiment_label = 'negative' THEN 1 ELSE 0 END) as negative_count
                FROM news_articles
            """))
            row = result.fetchone()
            return dict(row._mapping) if row else {}
    except Exception as e:
        logger.warning(f"Could not get table stats: {e}")
        return {}


def run_loading(processed_filepath: str, **context) -> int:
    """
    Fungsi utama loading yang dipanggil oleh Airflow.

    Parameter:
        processed_filepath : Path ke file CSV yang sudah dianalisis

    Return:
        Jumlah record yang berhasil diinsert
    """
    logger.info("=" * 60)
    logger.info("Starting LOADING phase")
    logger.info("=" * 60)

    # 1. Load data dari CSV
    logger.info(f"Loading data from: {processed_filepath}")
    df = pd.read_csv(processed_filepath)
    logger.info(f"Loaded {len(df)} records to insert")

    if len(df) == 0:
        logger.warning("No data to load into PostgreSQL!")
        return 0

    # 2. Buat koneksi ke database
    engine = get_db_engine()

    # 3. Siapkan DataFrame
    df_prepared = prepare_dataframe_for_insert(df)

    # 4. Insert ke PostgreSQL
    records_inserted = upsert_to_postgres(df_prepared, engine)

    # 5. Tampilkan statistik database setelah insert
    stats = get_table_stats(engine)
    if stats:
        logger.info("\n📊 Database Statistics after load:")
        logger.info(f"  Total records in DB : {stats.get('total_records', 'N/A')}")
        logger.info(f"  Unique sources      : {stats.get('unique_sources', 'N/A')}")
        logger.info(f"  Positive articles   : {stats.get('positive_count', 'N/A')}")
        logger.info(f"  Neutral articles    : {stats.get('neutral_count', 'N/A')}")
        logger.info(f"  Negative articles   : {stats.get('negative_count', 'N/A')}")

    logger.info(f"\n✅ Successfully loaded {records_inserted} records to '{TARGET_TABLE}'")
    logger.info("LOADING phase completed successfully!")

    return records_inserted


# ============================================================
# TESTING
# ============================================================
if __name__ == '__main__':
    import sys

    if len(sys.argv) < 2:
        print("Usage: python loader.py <path_to_processed_csv>")
        sys.exit(1)

    count = run_loading(sys.argv[1])
    print(f"\n✅ Loading complete! {count} records inserted to database")
