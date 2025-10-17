from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import os
import shutil
import sys
import traceback

# --- Fix import paths for Docker ---
BASE_DIR = os.path.dirname(__file__)
LIBS_DIR = os.path.join(BASE_DIR, 'libs')
sys.path.append(LIBS_DIR)

from parser import parse_file
from loader import load_to_mysql

# --- Folder structure ---
INPUT = os.path.join(BASE_DIR, 'input')
ARCHIVE = os.path.join(BASE_DIR, 'archive')
ERROR = os.path.join(BASE_DIR, 'error')
LOGS = os.path.join(BASE_DIR, 'logs')

# --- Ensure folders exist ---
for folder in [INPUT, ARCHIVE, ERROR, LOGS]:
    os.makedirs(folder, exist_ok=True)


def process_file():
    """Main ETL pipeline for PGW CDR processing"""
    try:
        files = [f for f in os.listdir(INPUT) if f.endswith('.csv')]
        if not files:
            print("No CSV files found in input directory.")
            return

        file_name = files[0]
        file_path = os.path.join(INPUT, file_name)
        print(f"Processing file: {file_name}")

        # --- Parse and validate ---
        valid, invalid, total, failed = parse_file(file_path, LOGS)
        print(f"Parsed {file_name} | Total={total}, Valid={len(valid)}, Failed={failed}")

        # --- Load valid data into MySQL (always write audit) ---
        load_to_mysql(valid, file_name, total, failed, LOGS)

        # --- Move files safely ---
        try:
            # Archive if at least one valid row exists, else move to error
            dest_dir = ARCHIVE if len(valid) > 0 else ERROR
            dest_path = os.path.join(dest_dir, file_name)

            # Remove any existing file with same name to avoid move error
            if os.path.exists(dest_path):
                os.remove(dest_path)

            shutil.move(file_path, dest_path)

            if len(valid) > 0:
                print(f"Moved {file_name} → archive/ (Valid={len(valid)}, Invalid={failed})")
            else:
                print(f" Moved {file_name} → error/ (No valid rows found)")

        except Exception as move_err:
            print(f" File movement failed for {file_name}: {move_err}")
            traceback.print_exc()
            # Don't raise to avoid Airflow marking DAG as failed
            pass

    except Exception as e:
        print(f"DAG Task Failed for {file_name}: {e}")
        traceback.print_exc()
        raise


# --- Define DAG ---
with DAG(
    dag_id='pgw_cdr_pipeline',
    start_date=datetime(2025, 10, 10),
    schedule_interval=None,
    catchup=False,
    tags=['pgw', 'etl', 'cdr'],
) as dag:
    run_etl = PythonOperator(
        task_id='process_file',
        python_callable=process_file
    )
