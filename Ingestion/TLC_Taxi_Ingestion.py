# Databricks notebook source
# MAGIC %md
# MAGIC # NOTE: This notebook downloads raw data files and is a one-time setup script.# It should be run separately as a regular job, NOT as part of the DLT pipeline.# # To run this as a job, remove it from the pipeline and schedule it separately.# Run this SQL in a separate SQL cell or notebook to create the volume:# CREATE VOLUME IF NOT EXISTS workspace.default.nyc_taxi_data_lake;

# COMMAND ----------


CAB_TYPES = ["yellow" , "green" , "fhv"]
YEARS = [2026 , 2025, 2024, 2023, 2022, 2021]
MONTHS = [f"{i:02d}" for i in range(1, 13)]

# COMMAND ----------

from pyspark.sql.functions import lit, current_timestamp
import requests
import os
import time
from datetime import datetime

# =========================
# CONFIG
# =========================

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
RAW_FILES_PATH = "/Volumes/workspace/default/nyc_taxi_data_lake/raw"
LOG_TABLE = "workspace.default.nyc_taxi_ingest_log"

# =========================
# HELPERS
# =========================

def download_and_save_parquet(url, output_path):
    """Download parquet file and save to Volume"""

    print(f"Downloading {url}")
    r = requests.get(url, stream=True)

    if r.status_code != 200:
        print(f"❌ Skipping (not found): {url} status code: {r.status_code} {r.reason}")
        time.sleep(1)
        return False

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    print(f"Saving to {output_path}")
    with open(output_path, 'wb') as f:
        f.write(r.content)
    time.sleep(3)
    return True

def log_ingest(cab_type, year, month, file_name, status):
    log_df = spark.createDataFrame(
        [(cab_type, year, month, file_name, status, datetime.now())],
        ["cab_type", "year", "month", "file_name", "status", "log_timestamp"]
    )
    log_df.write.mode("append").saveAsTable(LOG_TABLE)

# =========================
# INGESTION LOOP
# =========================

current_year = datetime.now().year
current_month = datetime.now().month
release_month = current_month - 2

start = time.time()
for cab_type in CAB_TYPES:
    for year in YEARS:
        if year == current_year:
            valid_months = [f"{i:02d}" for i in range(1, release_month + 1)] if release_month > 0 else []
        else:
            valid_months = MONTHS

        for month in valid_months:
            file_name = f"{cab_type}_tripdata_{year}-{month}.parquet"
            url = f"{BASE_URL}/{file_name}"
            partition_dir = f"{RAW_FILES_PATH}/year={year}/month={month}/cab_type={cab_type}"
            output_file = f"{partition_dir}/{file_name}"

            if os.path.exists(output_file):
                print(f"✅ File already exists, skipping: {output_file}")
                #log_ingest(cab_type, year, month, file_name, "exists")
                continue

            success = download_and_save_parquet(url, output_file)
            if not success:
                if not os.path.exists(output_file):
                    print(f"❌ File not found: {output_file}")
                    log_ingest(cab_type, year, month, file_name, "not_found")
                else:
                    print(f"❌ File download failed: {output_file}")
                    log_ingest(cab_type, year, month, file_name, "download_failed")
                continue

            print(f"✅ Saved: {file_name}")
            #log_ingest(cab_type, year, month, file_name, "saved")

end = time.time()
print(f"🕒 Total time: {end - start} seconds")
print("\n🚀 Raw data ingestion complete")
print(f"📁 Files saved to: {RAW_FILES_PATH}")

# COMMAND ----------

