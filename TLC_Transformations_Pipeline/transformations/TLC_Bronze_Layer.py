# Databricks notebook source
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import lit, col, year, month, current_timestamp, coalesce

# =========================
# CONFIG
# =========================

RAW_FILES_PATH = "/Volumes/workspace/default/nyc_taxi_data_lake/raw"

# Schema hints to force TIMESTAMP instead of TIMESTAMP_NTZ
# This avoids requiring the timestampNtz Delta feature
YELLOW_GREEN_TIMESTAMP_HINTS = """
    tpep_pickup_datetime TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    lpep_pickup_datetime TIMESTAMP,
    lpep_dropoff_datetime TIMESTAMP
"""

FHV_TIMESTAMP_HINTS = """
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP
"""

# =========================
# SCHEMA NORMALIZATION HELPERS
# =========================

def normalize_yellow_green(df):
    """Normalize yellow/green cab schema with flexible type conversion"""
    
    # Handle airport_fee case variations
    if "Airport_fee" in df.columns and "airport_fee" not in df.columns:
        df = df.withColumnRenamed("Airport_fee", "airport_fee")
    elif "Airport_fee" in df.columns and "airport_fee" in df.columns:
        df = df.withColumn("airport_fee", coalesce(col("airport_fee"), col("Airport_fee")))
        df = df.drop("Airport_fee")
    
    # Cast all columns to target types (timestamps already handled by schema hints)
    type_mappings = {
        "VendorID": "long",
        "passenger_count": "double", 
        "trip_distance": "double",
        "RatecodeID": "double",
        "store_and_fwd_flag": "string",
        "PULocationID": "long",
        "DOLocationID": "long",
        "payment_type": "long",
        "fare_amount": "double",
        "extra": "double",
        "mta_tax": "double",
        "tip_amount": "double",
        "tolls_amount": "double",
        "improvement_surcharge": "double",
        "total_amount": "double",
        "congestion_surcharge": "double",
        "airport_fee": "double",
        "ehail_fee": "double",
        "trip_type": "double",
        "cbd_congestion_fee": "double"
    }
    
    for col_name, col_type in type_mappings.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, col(col_name).cast(col_type))
    
    return df


def normalize_fhv(df):
    """Normalize FHV/FHVHV schema"""
    
    # Cast all columns to target types (timestamps already handled by schema hints)
    type_mappings = {
        "hvfhs_license_num": "string",
        "dispatching_base_num": "string",
        "originating_base_num": "string",
        "PULocationID": "long",
        "DOLocationID": "long",
        "trip_miles": "double",
        "trip_time": "long",
        "base_passenger_fare": "double",
        "tolls": "double",
        "bcf": "double",
        "sales_tax": "double",
        "congestion_surcharge": "double",
        "airport_fee": "double",
        "tips": "double",
        "driver_pay": "double",
        "shared_request_flag": "string",
        "shared_match_flag": "string",
        "access_a_ride_flag": "string",
        "wav_request_flag": "string",
        "wav_match_flag": "string"
    }
    
    for col_name, col_type in type_mappings.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, col(col_name).cast(col_type))
    
    return df

# =========================
# BRONZE LAYER STREAMING TABLES
# =========================

@dp.table(
    comment="Bronze layer: Yellow taxi trips from Volume using Auto Loader",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.zOrderCols": "year,month"
    },
    partition_cols=["year", "month"]
)
def bronze_yellow_taxi():
    """
    Ingest yellow taxi parquet files from Volume.
    Auto Loader incrementally processes new files.
    """
    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", YELLOW_GREEN_TIMESTAMP_HINTS)
        .load(f"{RAW_FILES_PATH}/year=*/month=*/cab_type=yellow")
    )
    
    # Apply schema normalization
    df = normalize_yellow_green(df)
    
    # Add metadata columns
    df = df \
        .withColumn("year", F.year(F.col("tpep_pickup_datetime"))) \
        .withColumn("month", F.month(F.col("tpep_pickup_datetime"))) \
        .withColumn("ingestion_time", F.current_timestamp())
    
    return df


@dp.table(
    comment="Bronze layer: Green taxi trips from Volume using Auto Loader",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.zOrderCols": "year,month"
    },
    partition_cols=["year", "month"]
)
def bronze_green_taxi():
    """
    Ingest green taxi parquet files from Volume.
    Auto Loader incrementally processes new files.
    """
    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", YELLOW_GREEN_TIMESTAMP_HINTS)
        .load(f"{RAW_FILES_PATH}/year=*/month=*/cab_type=green")
    )
    
    # Apply schema normalization
    df = normalize_yellow_green(df)
    
    # Add metadata columns
    df = df \
        .withColumn("year", F.year(F.col("lpep_pickup_datetime"))) \
        .withColumn("month", F.month(F.col("lpep_pickup_datetime"))) \
        .withColumn("ingestion_time", F.current_timestamp())
    
    return df


@dp.table(
    comment="Bronze layer: For-Hire Vehicle (FHV/FHVHV) trips from Volume using Auto Loader",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.zOrderCols": "year,month"
    },
    partition_cols=["year", "month"]
)
def bronze_fhv_taxi():
    """
    Ingest FHV/FHVHV taxi parquet files from Volume.
    Auto Loader incrementally processes new files.
    """
    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", FHV_TIMESTAMP_HINTS)
        .load(f"{RAW_FILES_PATH}/year=*/month=*/cab_type=fhv")
    )
    
    # Apply schema normalization
    df = normalize_fhv(df)
    
    # Add metadata columns
    df = df \
        .withColumn("year", F.year(F.col("pickup_datetime"))) \
        .withColumn("month", F.month(F.col("pickup_datetime"))) \
        .withColumn("ingestion_time", F.current_timestamp())
    
    return df