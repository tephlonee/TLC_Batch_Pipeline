# Databricks notebook source
# DBTITLE 1,Silver Layer Configuration and Helper Functions
from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, quarter, month, hour, minute,
    when, lit, to_timestamp, year, current_timestamp
)
from pyspark.sql.types import *

# =========================
# CONFIG
# =========================

# NYC Airport Location IDs (based on TLC Taxi Zone lookup)
AIRPORT_LOCATION_IDS = [
    132,  # JFK Airport
    138,  # LaGuardia Airport
    1     # Newark Airport (EWR)
]

# =========================
# ENRICHMENT FUNCTIONS
# =========================

def add_time_enrichments(df, pickup_col="tpep_pickup_datetime"):
    """
    Add time-based enrichment columns:
    - pickup_quarter: Quarter of the year (1-4)
    - pickup_month: Month of the year (1-12)
    - pickup_hour: Hour of the day (0-23)
    - time_of_day: Categorized time period
    """
    
    # Extract time components
    df = df.withColumn("pickup_quarter", quarter(col(pickup_col)))
    df = df.withColumn("pickup_month", month(col(pickup_col)))
    df = df.withColumn("pickup_hour", hour(col(pickup_col)))
    
    # Categorize time of day based on hour
    # Morning: 6-9 AM
    # Mid-Morning: 9 AM-12 PM
    # Lunch Time: 12-2 PM
    # Afternoon: 2-5 PM
    # Evening: 5-9 PM
    # Night: 9 PM-6 AM
    df = df.withColumn(
        "time_of_day",
        when((col("pickup_hour") >= 6) & (col("pickup_hour") < 9), "Morning")
        .when((col("pickup_hour") >= 9) & (col("pickup_hour") < 12), "Mid-Morning")
        .when((col("pickup_hour") >= 12) & (col("pickup_hour") < 14), "Lunch Time")
        .when((col("pickup_hour") >= 14) & (col("pickup_hour") < 17), "Afternoon")
        .when((col("pickup_hour") >= 17) & (col("pickup_hour") < 21), "Evening")
        .otherwise("Night")
    )
    
    return df


def add_location_enrichments(df):
    """
    Add location-based enrichment columns:
    - is_airport_pickup: Boolean flag for airport pickups
    - is_airport_dropoff: Boolean flag for airport dropoffs
    - airport_name: Name of the airport (if applicable)
    """
    
    # Flag for airport pickup
    df = df.withColumn(
        "is_airport_pickup",
        col("PULocationID").isin(AIRPORT_LOCATION_IDS)
    )
    
    # Flag for airport dropoff
    df = df.withColumn(
        "is_airport_dropoff",
        col("DOLocationID").isin(AIRPORT_LOCATION_IDS)
    )
    
    # Identify specific airport for pickup
    df = df.withColumn(
        "airport_name",
        when(col("PULocationID") == 132, "JFK")
        .when(col("PULocationID") == 138, "LaGuardia")
        .when(col("PULocationID") == 1, "Newark")
        .otherwise(None)
    )
    
    return df

# COMMAND ----------

# DBTITLE 1,Additional Enrichment Functions
from pyspark.sql.functions import (
    col, quarter, month, hour, minute, dayofweek, date_format, to_date,
    when, lit, to_timestamp, year, unix_timestamp, round, expr
)

# Manhattan TLC Taxi Zone Location IDs (based on TLC lookup)
MANHATTAN_LOCATION_IDS = [
    4, 24, 41, 42, 43, 45, 48, 50, 68, 79, 87, 88, 100, 103, 107, 113, 114, 116, 120, 125, 127, 128, 129, 137, 140, 141, 142, 143, 144, 148, 151, 152, 153, 158, 161, 162, 163, 164, 166, 170, 186, 202, 211, 224, 230, 231, 232, 233, 234, 236, 237, 238, 239, 243, 244, 246, 249, 250, 251, 252, 253, 254, 255, 256, 257, 258, 260
]

def add_trip_features(df, pickup_col, dropoff_col, distance_col="trip_distance", tip_col="tip_amount"):
    """Add trip-level features: duration, speed, validity"""
    # Trip duration in minutes
    df = df.withColumn(
        "trip_duration_minutes",
        (unix_timestamp(col(dropoff_col)) - unix_timestamp(col(pickup_col))) / 60
    )
    # Average speed in mph
    df = df.withColumn(
        "average_speed_mph",
        when(col("trip_duration_minutes") > 0, col(distance_col) / (col("trip_duration_minutes") / 60)).otherwise(None)
    )
    # Valid trip flag
    df = df.withColumn(
        "is_valid_trip",
        (col("trip_duration_minutes") > 0) & (col(distance_col) > 0)
    )
    return df

def add_temporal_features(df, pickup_col):
    """Add temporal features: day of week, weekend flag, rush hour"""
    # Day of week (1=Sunday, 2=Monday, ..., 7=Saturday)
    df = df.withColumn("pickup_day_of_week", dayofweek(col(pickup_col)))
    # Day name
    df = df.withColumn("pickup_day_name", date_format(col(pickup_col), "EEEE"))
    # Weekend flag
    df = df.withColumn("is_weekend", col("pickup_day_of_week").isin([1, 7]))
    # Rush hour: 7-10 AM, 4-7 PM weekdays (Mon-Fri)
    df = df.withColumn(
        "is_rush_hour",
        when(
            (col("pickup_day_of_week").between(2, 6)) &
            (
                ((col("pickup_hour") >= 7) & (col("pickup_hour") < 10)) |
                ((col("pickup_hour") >= 16) & (col("pickup_hour") < 19))
            ),
            True
        ).otherwise(False)
    )
    # Pickup date (date only)
    df = df.withColumn("pickup_date", to_date(col(pickup_col)))
    return df

def add_location_features(df):
    """Add location-based features: Manhattan flags, trip types"""
    # Manhattan pickup/dropoff flag
    df = df.withColumn(
        "is_manhattan_pickup",
        col("PULocationID").isin(MANHATTAN_LOCATION_IDS)
    )
    df = df.withColumn(
        "is_manhattan_dropoff",
        col("DOLocationID").isin(MANHATTAN_LOCATION_IDS)
    )
    df = df.withColumn(
        "is_manhattan",
        col("is_manhattan_pickup") | col("is_manhattan_dropoff")
    )
    # Trip type: intra-borough, inter-borough, airport
    df = df.withColumn(
        "trip_type",
        when(col("is_airport_pickup") | col("is_airport_dropoff"), "Airport")
        .when(col("is_manhattan_pickup") & col("is_manhattan_dropoff"), "Intra-Manhattan")
        .when(col("is_manhattan_pickup") != col("is_manhattan_dropoff"), "Inter-Borough")
        .otherwise("Other")
    )
    return df

def add_business_metrics(df, distance_col="trip_distance", fare_col="total_amount", tip_col="tip_amount"):
    """Add business metrics: revenue per mile, tip percentage, fare efficiency"""
    # Revenue per mile
    df = df.withColumn(
        "revenue_per_mile",
        when(col(distance_col) > 0, col(fare_col) / col(distance_col)).otherwise(None)
    )
    # Tip percentage
    df = df.withColumn(
        "tip_percentage",
        when(col(fare_col) > 0, round(col(tip_col) / col(fare_col) * 100, 2)).otherwise(None)
    )
    # Fare efficiency: fare per minute
    df = df.withColumn(
        "fare_efficiency",
        when(col("trip_duration_minutes") > 0, col(fare_col) / col("trip_duration_minutes")).otherwise(None)
    )
    return df

def add_all_enrichments(df, pickup_col, dropoff_col, distance_col="trip_distance", fare_col="total_amount", tip_col="tip_amount"):
    """Apply all enrichment functions to the DataFrame"""
    df = add_time_enrichments(df, pickup_col)
    df = add_location_enrichments(df)
    df = add_trip_features(df, pickup_col, dropoff_col, distance_col, tip_col)
    df = add_temporal_features(df, pickup_col)
    df = add_location_features(df)
    df = add_business_metrics(df, distance_col, fare_col, tip_col)
    return df

# COMMAND ----------

# DBTITLE 1,Silver Layer Streaming Tables


@dp.table(
    comment="Silver layer: Enriched yellow taxi trips with time, location, and business metrics",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.zOrderCols": "pickup_date,time_of_day",
        "delta.feature.timestampNtz": "supported"  # Add this line
    },
    partition_cols=["year", "month"]
)
def silver_yellow_taxi():
    """
    Enriched yellow taxi trips from bronze layer.
    Includes time-based, location-based, trip, and business enrichments.
    """
    # Read from bronze streaming table
    df = spark.readStream.table("bronze_yellow_taxi")
    
    # Apply all enrichments
    df_enriched = add_all_enrichments(
        df=df,
        pickup_col="tpep_pickup_datetime",
        dropoff_col="tpep_dropoff_datetime",
        distance_col="trip_distance",
        fare_col="total_amount",
        tip_col="tip_amount"
    )
    
    # Add transformation timestamp
    df_enriched = df_enriched.withColumn("transformation_time", current_timestamp())
    
    return df_enriched


@dp.table(
    comment="Silver layer: Enriched green taxi trips with time, location, and business metrics",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.zOrderCols": "pickup_date,time_of_day",
        "delta.feature.timestampNtz": "supported"  # Add this line
    },
    partition_cols=["year", "month"]
)
def silver_green_taxi():
    """
    Enriched green taxi trips from bronze layer.
    Includes time-based, location-based, trip, and business enrichments.
    """
    # Read from bronze streaming table
    df = spark.readStream.table("bronze_green_taxi")
    
    # Apply all enrichments
    df_enriched = add_all_enrichments(
        df=df,
        pickup_col="lpep_pickup_datetime",
        dropoff_col="lpep_dropoff_datetime",
        distance_col="trip_distance",
        fare_col="total_amount",
        tip_col="tip_amount"
    )
    
    # Add transformation timestamp
    df_enriched = df_enriched.withColumn("transformation_time", current_timestamp())
    
    return df_enriched