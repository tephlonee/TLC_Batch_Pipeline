# NYC TLC Taxi Data Pipeline: Medallion Lakehouse on Databricks

An end-to-end data engineering pipeline that ingests, cleans, enriches and models **NYC Taxi & Limousine Commission (TLC) trip records** for analytics. It runs on **Databricks** with **Lakeflow Declarative Pipelines (Delta Live Tables)**, **Auto Loader**, **Delta Lake** and **Unity Catalog Volumes**, and follows the **Bronze → Silver → Gold medallion architecture**.

The pipeline covers **Yellow taxi, Green taxi and For-Hire Vehicle (FHV)** trips from **2021 to the present**. That is several years of monthly Parquet releases, with hundreds of millions of rows.

---

## Architecture

```mermaid
flowchart LR
    A[NYC TLC CloudFront<br/>Monthly Parquet files] -->|Python ingestion job<br/>requests + retry/skip logic| B[(Unity Catalog Volume<br/>raw/year=/month=/cab_type=)]
    B -->|Auto Loader<br/>cloudFiles streaming| C[Bronze<br/>bronze_yellow_taxi<br/>bronze_green_taxi<br/>bronze_fhv_taxi]
    C -->|Streaming enrichment| D[Silver<br/>silver_yellow_taxi<br/>silver_green_taxi]
    D -->|Aggregation + dimensional modeling| E[Gold<br/>fact_taxi_trip_*<br/>dim_time, dim_payment_type_*<br/>dim_airport_location_*]
    B -.->|failures logged| L[(nyc_taxi_ingest_log)]
```

| Layer | Purpose | Tables |
|-------|---------|--------|
| **Raw** | Original Parquet files, Hive-style partitioned by `year / month / cab_type` | Unity Catalog Volume `nyc_taxi_data_lake/raw` |
| **Bronze** | Incremental streaming ingestion; schema normalization and type alignment across years | `bronze_yellow_taxi`, `bronze_green_taxi`, `bronze_fhv_taxi` |
| **Silver** | Cleaned, enriched trip-level data with derived time, location and business features | `silver_yellow_taxi`, `silver_green_taxi` |
| **Gold** | Star-schema facts and dimensions, ready for BI and analytics | `fact_taxi_trip_yellow`, `fact_taxi_trip_green`, `dim_time`, `dim_payment_type_yellow/green`, `dim_airport_location_yellow/green` |

---

## Tech Stack

- **Platform:** Databricks (Unity Catalog, Volumes)
- **Orchestration / ETL:** Lakeflow Declarative Pipelines (Delta Live Tables, `pyspark.pipelines`)
- **Processing:** Apache Spark / PySpark Structured Streaming
- **Ingestion:** Databricks Auto Loader (`cloudFiles`), Python `requests`
- **Storage:** Delta Lake (partitioning, Z-ordering, auto-optimize)
- **Data source:** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

---

## Project Structure

```
TLC_Pipeline/
├── Ingestion/
│   ├── TLC_Taxi_Ingestion.py          # Downloads raw monthly Parquet files into a UC Volume
│   └── ingestion_validation.py        # Placeholder for post-ingestion validation checks
└── TLC_Transformations_Pipeline/
    └── transformations/
        ├── TLC_Bronze_Layer.py        # Auto Loader streaming tables + schema normalization
        ├── TLC_Silver_Layer.py        # Feature enrichment (time, location, trip, business)
        └── TLC_Gold_Layer..py         # Fact & dimension tables (star schema)
```

---

## Pipeline Details

### 1. Ingestion (`Ingestion/TLC_Taxi_Ingestion.py`)

A standalone Databricks job, kept separate from the declarative pipeline, that pulls monthly trip files from the TLC CloudFront endpoint.

- Loops over **cab type × year × month** (yellow, green, FHV; 2021 to the current year).
- **Accounts for the publishing lag:** TLC releases data about 2 months late, so for the current year the job only requests months that should already be published.
- **Idempotent:** files already in the Volume are skipped, so the job can be re-run safely.
- Writes to a **Hive-style partitioned layout** (`year=YYYY/month=MM/cab_type=X`) that Auto Loader can glob.
- **Audit logging:** missing or failed downloads are written to the Delta table `nyc_taxi_ingest_log` for observability.
- Throttles its requests so the public endpoint is not overloaded.

### 2. Bronze Layer (`TLC_Bronze_Layer.py`)

Streaming tables built with **Auto Loader**, so each pipeline run processes only new files.

- **Handles schema drift across years.** TLC has changed column names and types over time. For example, `Airport_fee` and `airport_fee` both appear and are merged with `coalesce`. Explicit type mappings make every file share a single consistent schema.
- **Schema hints** force pickup and dropoff columns to `TIMESTAMP` instead of `TIMESTAMP_NTZ`, which avoids Delta feature-compatibility issues.
- Adds `year`, `month` and `ingestion_time` metadata columns.
- Tables are **partitioned by year and month** and **Z-ordered** for query pruning.

### 3. Silver Layer (`TLC_Silver_Layer.py`)

Reads Bronze as a stream and applies a modular set of enrichment functions:

| Category | Derived features |
|----------|------------------|
| **Time** | `pickup_quarter`, `pickup_month`, `pickup_hour`, `time_of_day` (Morning / Mid-Morning / Lunch / Afternoon / Evening / Night) |
| **Temporal** | `pickup_date`, `pickup_day_of_week`, `pickup_day_name`, `is_weekend`, `is_rush_hour` (weekdays 7–10 AM, 4–7 PM) |
| **Location** | `is_airport_pickup/dropoff`, `airport_name` (JFK, LaGuardia, Newark), `is_manhattan_pickup/dropoff`, `trip_type` (Airport / Intra-Manhattan / Inter-Borough / Other) |
| **Trip** | `trip_duration_minutes`, `average_speed_mph`, `is_valid_trip` |
| **Business** | `revenue_per_mile`, `tip_percentage`, `fare_efficiency` (revenue per minute) |

The enrichments are written as small, reusable functions (`add_time_enrichments`, `add_trip_features`, `add_business_metrics`, …) and composed through `add_all_enrichments()`. Yellow and green taxis share the same logic and only pass different column names.

### 4. Gold Layer (`TLC_Gold_Layer..py`)

A **star schema** for analytics:

- **Fact tables** (`fact_taxi_trip_yellow`, `fact_taxi_trip_green`) aggregate trips by payment type, pickup/dropoff zone, date, time of day, weekend/rush-hour flags, airport flags and trip type. Each row includes:
  - Volume: `trip_count`, `total_distance`, `avg_distance`
  - Revenue: `total_revenue`, `avg_revenue`, `total_fare`, `avg_fare`, plus min, max and standard deviation
  - Tips: `total_tips`, `avg_tip`, `avg_tip_percentage`
  - Operations: `avg_trip_duration`, `avg_speed`, `avg_passengers`
  - Surcharges: tolls, congestion surcharge, airport fee
- **Dimension tables:** `dim_time`, `dim_payment_type_*` and `dim_airport_location_*`.

---

## Getting Started

### Prerequisites
- A Databricks workspace with **Unity Catalog** enabled (Free Edition works)
- Permission to create Volumes and Lakeflow Declarative Pipelines

### 1. Create the Volume
```sql
CREATE VOLUME IF NOT EXISTS workspace.default.nyc_taxi_data_lake;
```

### 2. Run the ingestion job
Import `Ingestion/TLC_Taxi_Ingestion.py` as a notebook and run it, or schedule it as a **Databricks Job** (for example, monthly). It fills `/Volumes/workspace/default/nyc_taxi_data_lake/raw`.

> Adjust `CAB_TYPES` and `YEARS` at the top of the script to control how much data is downloaded.

### 3. Create the declarative pipeline
1. In Databricks, go to **Jobs & Pipelines → Create → ETL Pipeline**.
2. Add the three files in `TLC_Transformations_Pipeline/transformations/` as source code.
3. Set the target catalog and schema (for example, `workspace.default`).
4. Click **Start**. The Bronze, Silver and Gold tables are created and their dependencies are resolved automatically.

### 4. Query the results
```sql
-- Revenue and tipping by time of day for airport trips
SELECT time_of_day,
       SUM(trip_count)          AS trips,
       SUM(total_revenue)       AS revenue,
       AVG(avg_tip_percentage)  AS avg_tip_pct
FROM fact_taxi_trip_yellow
WHERE is_airport_pickup OR is_airport_dropoff
GROUP BY time_of_day
ORDER BY revenue DESC;
```

---

## Key Engineering Decisions

- **Ingestion is separate from transformation.** The download job runs on its own schedule, while the declarative pipeline handles only transformations. Each part can be retried and scaled independently.
- **Incremental processing everywhere.** Auto Loader and streaming tables mean each run processes only new monthly files, never the full history.
- **Schema normalization at Bronze.** Dealing with years of upstream schema changes early keeps the downstream layers simple.
- **Physical layout tuned for queries.** Year/month partitioning plus Z-ordering on common filter columns (`pickup_date`, `time_of_day`, `payment_type`).
- **Reusable, testable transformations.** Enrichment logic is written as pure DataFrame-in, DataFrame-out functions.

---

## Roadmap

- [ ] Silver and Gold layers for FHV trips
- [ ] Data quality expectations (`@dp.expect`) such as non-negative fares, valid durations and filtering on `is_valid_trip`
- [ ] Join with the TLC Taxi Zone lookup table for borough and zone names
- [ ] Post-ingestion validation (`ingestion_validation.py`): row counts, schema checks, file completeness
- [ ] Unit tests for the enrichment functions with `pytest` + local Spark
- [ ] BI dashboard (Databricks AI/BI or Power BI) on the Gold layer
- [ ] CI/CD with Databricks Asset Bundles

---

## Data Source & License

Trip data is provided by the [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) and is publicly available. This project is for educational and portfolio purposes.

## Author

**[Your Name]**: Data Engineer
[LinkedIn](https://www.linkedin.com/in/your-profile) · [GitHub](https://github.com/your-username)
