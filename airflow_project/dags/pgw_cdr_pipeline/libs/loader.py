import mysql.connector
import json
import traceback
from datetime import datetime

# MySQL configuration - match your docker-compose credentials
MYSQL_CONF = {
    "host": "mysql",        # use docker service name, NOT localhost
    "user": "pgwuser",      # change if different in docker-compose
    "password": "pgwpass",  # change if different in docker-compose
    "database": "pgw",
    "port": 3306,
    "autocommit": False
}


def load_to_mysql(valid_data, file_name, total, failed, log_dir=None):
    """
    Load valid records into staging and write an audit log entry.
    Called from the Airflow DAG.
    """

    conn = None
    cursor = None
    inserted_records = 0

    try:
        # --- Connect to MySQL ---
        conn = mysql.connector.connect(**MYSQL_CONF)
        cursor = conn.cursor()

        print(f"[loader] Connected to MySQL for file: {file_name}")

        # --- Insert valid rows into staging table ---
        if valid_data and len(valid_data) >= 0:
            print(f"[loader] Inserting {len(valid_data)} valid rows into staging...")
            insert_query = """
                INSERT INTO staging (
                    servedImsi, msisdn, start_time, end_time,
                    duration_seconds, apn, charging_id, raw_json
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """

            for row in valid_data:
                try:
                    cursor.execute(insert_query, (
                        row.get("servedImsi"),
                        row.get("msisdn"),
                        row.get("start_time"),
                        row.get("end_time"),
                        row.get("duration_seconds"),
                        row.get("apn"),
                        row.get("charging_id"),
                        json.dumps(row)
                    ))
                except Exception as e:
                    print(f"[loader]  Skipping row due to error: {e}")
                    continue

            inserted_records = len(valid_data)
            print(f"[loader]  Inserted {inserted_records} rows into staging.")
        else:
            print("[loader] No valid data to insert into staging.")

        # --- Insert into audit_log (always executed) ---
        audit_query = """
            INSERT INTO audit_log (
                file_name, total_records, inserted_records,
                failed_records, details, load_time
            ) VALUES (%s, %s, %s, %s, %s, %s)
        """

        details = f"Inserted {inserted_records} valid rows, {failed} failed."
        cursor.execute(audit_query, (
            file_name,
            total,
            inserted_records,
            failed,
            details,
            datetime.now()
        ))

        # --- Commit all changes ---
        conn.commit()
        print(f"[loader]Audit log written for {file_name} | total={total} inserted={inserted_records} failed={failed}")

    except Exception as e:
        if conn:
            conn.rollback()
        print(f"[loader] Error loading to MySQL for {file_name}: {e}")
        traceback.print_exc()
        raise
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()
        print(f"[loader] Connection closed for {file_name}")
