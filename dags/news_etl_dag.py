"""
news_etl_dag.py
===============
DAG (Directed Acyclic Graph) utama untuk Global News ETL Pipeline.

Apa itu DAG?
DAG adalah blueprint yang mendefinisikan:
- Task apa yang harus dijalankan
- Urutan task (dependencies)
- Kapan dijalankan (schedule)
- Apa yang dilakukan jika gagal

Alur Pipeline:
┌─────────────────────────────────────────────────────────────┐
│                                                              │
│  extract_news ──► transform_news ──► analyze_sentiment       │
│                                              │               │
│                                              ▼               │
│                                       load_to_postgres       │
│                                              │               │
│                                              ▼               │
│                                       notify_completion      │
│                                                              │
└─────────────────────────────────────────────────────────────┘

Schedule: Setiap 1 jam (cron: '0 * * * *')

Konsep Airflow yang dipelajari:
- DAG definition
- PythonOperator
- XCom (cross-task communication)
- Task dependencies
- Error handling dengan on_failure_callback
"""

import os
import sys
import logging
from datetime import datetime, timedelta

# Airflow imports
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Tambahkan folder scripts ke Python path
# Agar kita bisa import dari scripts/
sys.path.insert(0, '/opt/airflow/scripts')

# Import fungsi dari script kita
from extractor          import run_extraction
from transformer        import run_transformation
from sentiment_analyzer import run_sentiment_analysis
from loader             import run_loading

# ============================================================
# LOGGER
# ============================================================
logger = logging.getLogger(__name__)


# ============================================================
# DEFAULT ARGUMENTS
# Konfigurasi default yang berlaku untuk semua task di DAG ini
# ============================================================
default_args = {
    # Pemilik DAG (untuk tampilan di UI)
    'owner': 'data_engineer',

    # Jika task gagal, apakah dicoba ulang?
    'retries': 2,

    # Jeda antar percobaan ulang (5 menit)
    'retry_delay': timedelta(minutes=5),

    # Email notifikasi jika gagal (set email Anda di sini)
    'email_on_failure': False,
    'email_on_retry': False,

    # Jangan jalankan backfill untuk run yang terlewat
    'depends_on_past': False,
}


# ============================================================
# WRAPPER FUNCTIONS
# Kita perlu wrapper karena Airflow PythonOperator
# menggunakan XCom untuk komunikasi antar task.
# XCom memungkinkan satu task mengirim data ke task lain.
# ============================================================

def extract_task(**context):
    """
    Wrapper untuk run_extraction().

    XCom Push: Mengirim path file raw ke task berikutnya.
    context['ti'] adalah TaskInstance object yang menyediakan XCom.
    """
    logger.info("Task: extract_news starting...")

    # Jalankan ekstraksi dan dapatkan path file
    raw_filepath = run_extraction(**context)

    # Push path file ke XCom agar bisa diambil task berikutnya
    # Key 'raw_filepath' adalah nama yang kita pakai untuk XCom
    context['ti'].xcom_push(key='raw_filepath', value=raw_filepath)

    logger.info(f"Task: extract_news complete. Raw file: {raw_filepath}")
    return raw_filepath


def transform_task(**context):
    """
    Wrapper untuk run_transformation().

    XCom Pull: Mengambil path file raw dari task sebelumnya.
    XCom Push: Mengirim path file processed ke task berikutnya.
    """
    logger.info("Task: transform_news starting...")

    # Pull path file raw dari task extract_news
    # task_ids='extract_news' → ambil dari task dengan nama itu
    raw_filepath = context['ti'].xcom_pull(
        task_ids='extract_news',
        key='raw_filepath'
    )

    if not raw_filepath:
        raise ValueError("No raw file path received from extract_news task!")

    logger.info(f"Received raw file from XCom: {raw_filepath}")

    # Jalankan transformasi
    processed_filepath = run_transformation(raw_filepath, **context)

    # Push path file processed ke XCom
    context['ti'].xcom_push(key='processed_filepath', value=processed_filepath)

    logger.info(f"Task: transform_news complete. Processed file: {processed_filepath}")
    return processed_filepath


def sentiment_task(**context):
    """
    Wrapper untuk run_sentiment_analysis().

    XCom Pull: Mengambil path file processed dari task sebelumnya.
    XCom Push: Mengirim path file analyzed ke task berikutnya.
    """
    logger.info("Task: analyze_sentiment starting...")

    # Pull path file dari task transform_news
    processed_filepath = context['ti'].xcom_pull(
        task_ids='transform_news',
        key='processed_filepath'
    )

    if not processed_filepath:
        raise ValueError("No processed file path received from transform_news task!")

    logger.info(f"Received processed file from XCom: {processed_filepath}")

    # Jalankan analisis sentimen
    analyzed_filepath = run_sentiment_analysis(processed_filepath, **context)

    # Push path file analyzed ke XCom
    context['ti'].xcom_push(key='analyzed_filepath', value=analyzed_filepath)

    logger.info(f"Task: analyze_sentiment complete. File: {analyzed_filepath}")
    return analyzed_filepath


def load_task(**context):
    """
    Wrapper untuk run_loading().

    XCom Pull: Mengambil path file analyzed dari task sebelumnya.
    XCom Push: Mengirim jumlah record yang diinsert.
    """
    logger.info("Task: load_to_postgres starting...")

    # Pull path file dari task analyze_sentiment
    analyzed_filepath = context['ti'].xcom_pull(
        task_ids='analyze_sentiment',
        key='analyzed_filepath'
    )

    if not analyzed_filepath:
        raise ValueError("No analyzed file path received from analyze_sentiment task!")

    logger.info(f"Received analyzed file from XCom: {analyzed_filepath}")

    # Jalankan loading ke PostgreSQL
    records_count = run_loading(analyzed_filepath, **context)

    # Push jumlah record sebagai result
    context['ti'].xcom_push(key='records_loaded', value=records_count)

    logger.info(f"Task: load_to_postgres complete. Records loaded: {records_count}")
    return records_count


def on_dag_failure(context):
    """
    Callback yang dipanggil jika DAG gagal.

    Di production, biasanya diisi dengan:
    - Kirim notifikasi Slack
    - Kirim email alert
    - Log ke monitoring system

    Untuk sekarang, kita hanya log error-nya.
    """
    dag_id = context['dag'].dag_id
    task_id = context['task'].task_id
    execution_date = context['execution_date']

    logger.error(
        f"DAG FAILURE! "
        f"dag_id={dag_id}, "
        f"task_id={task_id}, "
        f"execution_date={execution_date}"
    )

    # TODO: Tambahkan notifikasi Slack/email di sini
    # slack_webhook.send_message(f"DAG {dag_id} failed at task {task_id}")


# ============================================================
# DAG DEFINITION
# Di sinilah kita mendefinisikan DAG dan semua task-nya
# ============================================================
with DAG(
    # Nama unik DAG (akan muncul di Airflow UI)
    dag_id='global_news_etl_pipeline',

    # Default args yang kita definisikan di atas
    default_args=default_args,

    # Deskripsi DAG (muncul di UI)
    description='ETL pipeline: Extract news from NewsAPI → Transform → Sentiment Analysis → Load to PostgreSQL',

    # Schedule: Jalankan setiap 1 jam
    # Format cron: 'menit jam hari bulan hari_minggu'
    # '0 * * * *' = setiap jam tepat (menit ke-0)
    schedule_interval='0 * * * *',

    # Tanggal mulai DAG aktif
    start_date=datetime(2024, 1, 1),

    # Jangan jalankan semua run yang terlewat saat pertama kali aktif
    catchup=False,

    # Tags untuk filter di UI Airflow
    tags=['etl', 'news', 'nlp', 'portfolio'],

    # Maksimal 1 run pada waktu bersamaan
    max_active_runs=1,

    # Callback jika DAG gagal
    on_failure_callback=on_dag_failure,

) as dag:

    # ----------------------------------------------------------
    # TASK 0: Start marker (visual di DAG graph)
    # EmptyOperator tidak melakukan apa-apa,
    # hanya sebagai titik awal yang visual
    # ----------------------------------------------------------
    start = EmptyOperator(
        task_id='start',
        dag=dag
    )

    # ----------------------------------------------------------
    # TASK 1: Extract
    # Ambil berita dari NewsAPI dan simpan ke raw/
    # ----------------------------------------------------------
    extract_news = PythonOperator(
        task_id='extract_news',
        python_callable=extract_task,
        # provide_context=True sudah default di Airflow 2.x
        dag=dag
    )

    # ----------------------------------------------------------
    # TASK 2: Transform
    # Bersihkan dan standarisasi data
    # ----------------------------------------------------------
    transform_news = PythonOperator(
        task_id='transform_news',
        python_callable=transform_task,
        dag=dag
    )

    # ----------------------------------------------------------
    # TASK 3: Sentiment Analysis
    # Analisis sentimen setiap artikel
    # ----------------------------------------------------------
    analyze_sentiment = PythonOperator(
        task_id='analyze_sentiment',
        python_callable=sentiment_task,
        dag=dag
    )

    # ----------------------------------------------------------
    # TASK 4: Load
    # Simpan hasil ke PostgreSQL
    # ----------------------------------------------------------
    load_to_postgres = PythonOperator(
        task_id='load_to_postgres',
        python_callable=load_task,
        dag=dag
    )

    # ----------------------------------------------------------
    # TASK 5: End marker
    # ----------------------------------------------------------
    end = EmptyOperator(
        task_id='end',
        dag=dag
    )

    # ----------------------------------------------------------
    # TASK DEPENDENCIES
    # Mendefinisikan urutan eksekusi menggunakan operator >>
    # A >> B berarti "B harus dijalankan setelah A selesai"
    # ----------------------------------------------------------
    start >> extract_news >> transform_news >> analyze_sentiment >> load_to_postgres >> end
