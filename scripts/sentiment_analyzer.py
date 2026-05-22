"""
sentiment_analyzer.py
=====================
Script untuk melakukan Sentiment Analysis pada teks berita.

Tanggung jawab:
- Baca processed data dari file CSV
- Analisis sentimen judul + deskripsi berita
- Tambahkan kolom sentiment_label dan sentiment_score
- Simpan kembali ke file CSV yang sama

Konsep Data Engineering yang dipelajari:
- Feature engineering (menambah kolom baru)
- NLP dasar dengan TextBlob dan VADER
- Batch processing

Tentang Sentiment Analysis:
- Menggunakan VADER (Valence Aware Dictionary and sEntiment Reasoner)
  yang lebih baik untuk teks pendek seperti headlines berita
- Score antara -1.0 (sangat negatif) sampai 1.0 (sangat positif)
- Label: 'positive' (>0.05), 'neutral' (-0.05 to 0.05), 'negative' (<-0.05)
"""

import os
import logging
import pandas as pd
from datetime import datetime, timezone
from pathlib import Path
from typing import Tuple

# VADER: Lebih akurat untuk berita dan social media
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

# ============================================================
# SETUP LOGGING
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger('sentiment_analyzer')

# ============================================================
# KONFIGURASI THRESHOLD SENTIMENT
# Nilai ini menentukan kapan sebuah teks dianggap positif/negatif
# VADER menggunakan compound score dari -1.0 hingga +1.0
# ============================================================
POSITIVE_THRESHOLD = 0.05   # compound score > 0.05 = positif
NEGATIVE_THRESHOLD = -0.05  # compound score < -0.05 = negatif
# Di antara dua threshold = netral


def get_sentiment_label(compound_score: float) -> str:
    """
    Mengkonversi compound score VADER menjadi label yang mudah dibaca.

    Threshold ini mengikuti rekomendasi paper asli VADER:
    - Hutto, C.J. & Gilbert, E.E. (2014). VADER: A Parsimonious
      Rule-based Model for Sentiment Analysis of Social Media Text.

    Parameter:
        compound_score : Float antara -1.0 dan 1.0

    Return:
        String: 'positive', 'neutral', atau 'negative'
    """
    if compound_score >= POSITIVE_THRESHOLD:
        return 'positive'
    elif compound_score <= NEGATIVE_THRESHOLD:
        return 'negative'
    else:
        return 'neutral'


def analyze_text_sentiment(text: str, analyzer: SentimentIntensityAnalyzer) -> Tuple[str, float]:
    """
    Menganalisis sentimen satu teks.

    VADER mengembalikan 4 score:
    - neg  : Proporsi teks yang negatif (0.0 - 1.0)
    - neu  : Proporsi teks yang netral (0.0 - 1.0)
    - pos  : Proporsi teks yang positif (0.0 - 1.0)
    - compound: Score gabungan (-1.0 sampai +1.0) -- ini yang kita pakai

    Parameter:
        text     : Teks yang akan dianalisis
        analyzer : Instance SentimentIntensityAnalyzer

    Return:
        Tuple (sentiment_label, compound_score)
    """
    if not text or not isinstance(text, str) or text.strip() == '':
        return 'neutral', 0.0

    try:
        scores = analyzer.polarity_scores(text)
        compound = scores['compound']
        label = get_sentiment_label(compound)
        return label, round(compound, 4)  # Round ke 4 desimal

    except Exception as e:
        logger.warning(f"Error analyzing sentiment for text: '{text[:50]}...' | Error: {e}")
        return 'neutral', 0.0


def analyze_article_sentiment(row: pd.Series, analyzer: SentimentIntensityAnalyzer) -> pd.Series:
    """
    Menganalisis sentimen satu baris artikel.

    Strategi: Gabungkan title + description untuk analisis yang lebih akurat.
    Memberikan bobot lebih besar ke title karena lebih informatif.

    Parameter:
        row      : Satu baris pandas DataFrame
        analyzer : Instance SentimentIntensityAnalyzer

    Return:
        pandas Series dengan dua kolom baru: sentiment_label, sentiment_score
    """
    title = str(row.get('title', ''))
    description = str(row.get('description', ''))

    # Gabungkan title (2x) dan description (1x) untuk memberi bobot lebih ke title
    # Contoh: "AI stocks surge AI stocks surge AI makes big leap forward..."
    combined_text = f"{title} {title} {description}"

    label, score = analyze_text_sentiment(combined_text, analyzer)

    return pd.Series({
        'sentiment_label': label,
        'sentiment_score': score
    })


def run_sentiment_analysis(processed_filepath: str, **context) -> str:
    """
    Fungsi utama sentiment analysis yang dipanggil oleh Airflow.

    Parameter:
        processed_filepath : Path ke file CSV dari task transform

    Return:
        Path file yang sudah ditambahkan kolom sentiment
    """
    logger.info("=" * 60)
    logger.info("Starting SENTIMENT ANALYSIS phase")
    logger.info("=" * 60)

    # 1. Load processed data
    logger.info(f"Loading processed data from: {processed_filepath}")
    df = pd.read_csv(processed_filepath)
    logger.info(f"Loaded {len(df)} articles for sentiment analysis")

    if len(df) == 0:
        logger.warning("No articles to analyze!")
        # Tambahkan kolom kosong agar schema konsisten
        df['sentiment_label'] = pd.Series(dtype='str')
        df['sentiment_score'] = pd.Series(dtype='float')
        df.to_csv(processed_filepath, index=False)
        return processed_filepath

    # 2. Inisialisasi VADER analyzer
    # SentimentIntensityAnalyzer() otomatis load lexicon VADER
    logger.info("Initializing VADER sentiment analyzer...")
    analyzer = SentimentIntensityAnalyzer()

    # 3. Jalankan analisis di setiap baris
    logger.info("Analyzing sentiment for all articles...")

    # Gunakan apply() untuk efisiensi daripada looping manual
    sentiment_results = df.apply(
        analyze_article_sentiment,
        axis=1,           # axis=1 = proses per baris (bukan per kolom)
        analyzer=analyzer
    )

    # 4. Tambahkan kolom hasil ke DataFrame
    df['sentiment_label'] = sentiment_results['sentiment_label']
    df['sentiment_score'] = sentiment_results['sentiment_score']

    # 5. Tampilkan statistik sentiment
    logger.info("\n📊 Sentiment Distribution:")
    sentiment_counts = df['sentiment_label'].value_counts()
    total = len(df)
    for label, count in sentiment_counts.items():
        percentage = (count / total) * 100
        logger.info(f"  {label:10s}: {count:4d} articles ({percentage:.1f}%)")

    logger.info(f"\n  Average score: {df['sentiment_score'].mean():.4f}")
    logger.info(f"  Min score    : {df['sentiment_score'].min():.4f}")
    logger.info(f"  Max score    : {df['sentiment_score'].max():.4f}")

    # 6. Contoh artikel untuk verifikasi manual
    logger.info("\n📝 Sample Results:")
    sample = df[['title', 'sentiment_label', 'sentiment_score']].head(5)
    for _, row in sample.iterrows():
        logger.info(f"  [{row['sentiment_label']:8s} | {row['sentiment_score']:+.4f}] "
                    f"{row['title'][:70]}...")

    # 7. Simpan kembali ke file yang sama (update dengan kolom sentiment)
    df.to_csv(processed_filepath, index=False, encoding='utf-8')
    logger.info(f"\nSentiment analysis results saved to: {processed_filepath}")

    logger.info("SENTIMENT ANALYSIS phase completed successfully!")
    return processed_filepath


# ============================================================
# TESTING
# ============================================================
if __name__ == '__main__':
    import sys

    if len(sys.argv) < 2:
        print("Usage: python sentiment_analyzer.py <path_to_processed_csv>")
        sys.exit(1)

    # Quick test dengan beberapa contoh teks
    print("\n🧪 Quick sentiment test:")
    test_analyzer = SentimentIntensityAnalyzer()
    test_texts = [
        "Bitcoin surges to record high as investors celebrate",
        "Stock market crashes amid economic uncertainty and fear",
        "Tech company releases new software update for users",
        "AI breakthrough could revolutionize healthcare forever",
        "Hackers steal millions in cryptocurrency exchange attack"
    ]
    for text in test_texts:
        label, score = analyze_text_sentiment(text, test_analyzer)
        print(f"  [{label:8s} | {score:+.4f}] {text}")

    print("\n📂 Analyzing file...")
    result = run_sentiment_analysis(sys.argv[1])
    print(f"\n✅ Analysis complete! Saved to: {result}")
