from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, sum, avg, min, max, stddev

# =========================
# DIMENSION TABLES
# =========================

@dp.table(
    name="dim_payment_type_yellow",
    comment="Payment type dimension for yellow cab"
)
def dim_payment_type_yellow():
    return (
        spark.read.table("silver_yellow_taxi")
        .select("payment_type")
        .distinct()
    )

@dp.table(
    name="dim_payment_type_green",
    comment="Payment type dimension for green cab"
)
def dim_payment_type_green():
    return (
        spark.read.table("silver_green_taxi")
        .select("payment_type")
        .distinct()
    )

@dp.table(
    name="dim_airport_location_yellow",
    comment="Airport location dimension for yellow cab"
)
def dim_airport_location_yellow():
    return (
        spark.read.table("silver_yellow_taxi")
        .select("PULocationID", "DOLocationID", "is_airport_pickup", "is_airport_dropoff", "airport_name")
        .distinct()
    )

@dp.table(
    name="dim_airport_location_green",
    comment="Airport location dimension for green cab"
)
def dim_airport_location_green():
    return (
        spark.read.table("silver_green_taxi")
        .select("PULocationID", "DOLocationID", "is_airport_pickup", "is_airport_dropoff", "airport_name")
        .distinct()
    )

@dp.table(
    name="dim_time",
    comment="Time dimension with temporal attributes"
)
def dim_time():
    return (
        spark.read.table("silver_yellow_taxi")
        .select(
            "pickup_date",
            "pickup_hour",
            "pickup_day_of_week",
            "pickup_day_name",
            "time_of_day",
            "is_weekend",
            "is_rush_hour"
        )
        .union(
            spark.read.table("silver_green_taxi")
            .select(
                "pickup_date",
                "pickup_hour",
                "pickup_day_of_week",
                "pickup_day_name",
                "time_of_day",
                "is_weekend",
                "is_rush_hour"
            )
        )
        .distinct()
    )

# =========================
# FACTS TABLES
# =========================

@dp.table(
    name="fact_taxi_trip_yellow",
    comment="Taxi trip facts for yellow cab with comprehensive business metrics",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.zOrderCols": "pickup_date,payment_type"
    }
)
def fact_taxi_trip_yellow():
    return (
        spark.read.table("silver_yellow_taxi")
        .groupBy(
            "payment_type",
            "PULocationID",
            "DOLocationID",
            "pickup_date",
            "time_of_day",
            "is_weekend",
            "is_rush_hour",
            "is_airport_pickup",
            "is_airport_dropoff",
            "trip_type"
        )
        .agg(
            # Trip metrics
            count("*").alias("trip_count"),
            sum("trip_distance").alias("total_distance"),
            avg("trip_distance").alias("avg_distance"),
            
            # Revenue metrics
            sum("total_amount").alias("total_revenue"),
            avg("total_amount").alias("avg_revenue"),
            sum("fare_amount").alias("total_fare"),
            avg("fare_amount").alias("avg_fare"),
            
            # Tip metrics
            sum("tip_amount").alias("total_tips"),
            avg("tip_amount").alias("avg_tip"),
            avg("tip_percentage").alias("avg_tip_percentage"),
            
            # Time metrics
            avg("trip_duration_minutes").alias("avg_trip_duration"),
            avg("average_speed_mph").alias("avg_speed"),
            
            # Additional charges
            sum("tolls_amount").alias("total_tolls"),
            sum("congestion_surcharge").alias("total_congestion_surcharge"),
            sum("airport_fee").alias("total_airport_fee"),
            
            # Passenger metrics
            avg("passenger_count").alias("avg_passengers"),
            
            # Statistical metrics
            stddev("total_amount").alias("stddev_revenue"),
            min("total_amount").alias("min_revenue"),
            max("total_amount").alias("max_revenue")
        )
    )

@dp.table(
    name="fact_taxi_trip_green",
    comment="Taxi trip facts for green cab with comprehensive business metrics",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.zOrderCols": "pickup_date,payment_type"
    }
)
def fact_taxi_trip_green():
    return (
        spark.read.table("silver_green_taxi")
        .groupBy(
            "payment_type",
            "PULocationID",
            "DOLocationID",
            "pickup_date",
            "time_of_day",
            "is_weekend",
            "is_rush_hour",
            "is_airport_pickup",
            "is_airport_dropoff",
            "trip_type"
        )
        .agg(
            # Trip metrics
            count("*").alias("trip_count"),
            sum("trip_distance").alias("total_distance"),
            avg("trip_distance").alias("avg_distance"),
            
            # Revenue metrics
            sum("total_amount").alias("total_revenue"),
            avg("total_amount").alias("avg_revenue"),
            sum("fare_amount").alias("total_fare"),
            avg("fare_amount").alias("avg_fare"),
            
            # Tip metrics
            sum("tip_amount").alias("total_tips"),
            avg("tip_amount").alias("avg_tip"),
            avg("tip_percentage").alias("avg_tip_percentage"),
            
            # Time metrics
            avg("trip_duration_minutes").alias("avg_trip_duration"),
            avg("average_speed_mph").alias("avg_speed"),
            
            # Additional charges
            sum("tolls_amount").alias("total_tolls"),
            sum("congestion_surcharge").alias("total_congestion_surcharge"),
            
            # Passenger metrics
            avg("passenger_count").alias("avg_passengers"),
            
            # Statistical metrics
            stddev("total_amount").alias("stddev_revenue"),
            min("total_amount").alias("min_revenue"),
            max("total_amount").alias("max_revenue")
        )
    )