import csv
import os
from datetime import datetime

def parse_file(file_path, logs_dir):
    """
    Parses and validates PGW CDR CSV file.
    Rules:
      - Treat blank fields as NULL
      - Only missing 'servedImsi' is invalid
      - Accept both '%Y-%m-%d %H:%M:%S' and '%d-%m-%Y %H:%M:%S' for startTime
      - Logs invalid rows into <filename>_errors.log
      - Returns accurate total, valid, and failed counts
    """

    valid_rows = []
    invalid_rows = []
    total = 0
    failed = 0

    file_name = os.path.basename(file_path)
    error_log = os.path.join(logs_dir, f"{file_name}_errors.log")

    # Clear old error logs if any
    if os.path.exists(error_log):
        os.remove(error_log)

    with open(file_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for idx, row in enumerate(reader, start=1):
            total += 1

            # Clean fields: strip blanks → None
            cleaned = {k: (v.strip() if v and v.strip() != "" else None) for k, v in row.items()}

            try:
                # ✅ Only servedImsi missing = invalid row
                if not cleaned.get("servedImsi"):
                    raise ValueError("Missing mandatory field: servedImsi")

                # ✅ Handle startTime: accept both date formats
                start_time = cleaned.get("startTime")
                if start_time:
                    parsed_time = None
                    for fmt in ("%Y-%m-%d %H:%M:%S", "%d-%m-%Y %H:%M:%S"):
                        try:
                            parsed_time = datetime.strptime(start_time, fmt)
                            break
                        except ValueError:
                            continue

                    if not parsed_time:
                        raise ValueError(f"Invalid date format: {start_time}")
                    cleaned["startTime"] = parsed_time.strftime("%Y-%m-%d %H:%M:%S")

                # ✅ If no exception → valid
                valid_rows.append(cleaned)

            except Exception as e:
                failed += 1
                invalid_rows.append(cleaned)
                with open(error_log, "a", encoding="utf-8") as elog:
                    elog.write(f"Row {idx} failed: {e} | {row}\n")

    print(f"✅ Parsed {file_name} | Total={total} | Valid={len(valid_rows)} | Invalid={failed}")
    return valid_rows, invalid_rows, total, failed
