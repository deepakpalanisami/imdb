# IMDb Lakehouse Pipeline using PySpark & ClickHouse

A modern Data Engineering project that builds an end-to-end analytical pipeline using **PySpark**, **ClickHouse**, **Docker**, and **Parquet**.

The pipeline ingests IMDb datasets, transforms and cleans the data using PySpark, stores it as partitioned Parquet files, and loads it into ClickHouse for fast OLAP analytics.

---

# Architecture

```
                 IMDb TSV Files
                       │
                       ▼
                 PySpark ETL
                       │
                       ▼
      Partitioned Parquet (Snappy)
                       │
                       ▼
                  ClickHouse
                       │
                       ▼
        SQL Analytics & Benchmarking
```

---

# Tech Stack

- Python 3.9
- PySpark 4.0.3
- ClickHouse 24.8
- Docker & Docker Compose
- Parquet
- clickhouse-connect

---

# Project Structure

```
imdb/
│
├── data/
│   ├── raw/
│   └── processed/
│
├── ddl/
│   └── create_movies_table.sql
│
├── scripts/
│   ├── etl_job.py
│   ├── load_to_olap.py
│   ├── query_olap.py
│   └── benchmark.py
│
├── sql/
│   ├── 01_top_movies.sql
│   ├── 02_movies_per_year.sql
│   ├── 03_genre_analysis.sql
│   ├── 04_runtime_analysis.sql
│   └── 05_top_voted.sql
│
├── docker-compose.yml
├── requirements.txt
├── check_schema.py
├── README.md
└── PROMPTS.md
```

---

# Dataset

Download the IMDb datasets from:

https://datasets.imdbws.com/

Required files:

```
title.basics.tsv
title.ratings.tsv
```

Place them inside:

```
data/raw/
```

---

# Setup

## Clone Repository

```bash
git clone <repository_url>
cd imdb
```

---

## Create Virtual Environment

```bash
python3 -m venv venv
```

Activate

macOS / Linux

```bash
source venv/bin/activate
```

---

## Install Dependencies

```bash
pip install -r requirements.txt
```

---

# Start ClickHouse

```bash
docker compose up -d
```

The project uses:

- Database: **imdb**
- Username: **default**
- Password: **password**

---

# Run ETL

```bash
python scripts/etl_job.py
```

This performs:

- Reads IMDb TSV files
- Filters Movie records
- Joins Ratings
- Cleans missing values
- Converts data types
- Writes Snappy compressed Parquet
- Partitions data by release year

Generated output:

```
data/processed/imdb_movies/
```

---

# Verify Schema

```bash
python check_schema.py
```

---

# Load into ClickHouse

```bash
python scripts/load_to_olap.py
```

This script:

- Creates the database
- Creates the MergeTree table
- Loads Parquet files
- Verifies record count

---

# Run Analytics

```bash
python scripts/query_olap.py
```

Queries included:

- Top Rated Movies
- Movies Released Per Year
- Genre Distribution

---

# Benchmark

```bash
python scripts/benchmark.py
```

Measures ClickHouse query execution time.

---

# SQL Queries

The project also includes reusable SQL scripts.

| File | Description |
|------|-------------|
| 01_top_movies.sql | Highest Rated Movies |
| 02_movies_per_year.sql | Movies Released Per Year |
| 03_genre_analysis.sql | Genre Distribution |
| 04_runtime_analysis.sql | Runtime Analysis |
| 05_top_voted.sql | Most Voted Movies |

---

# Features

- Modular PySpark ETL
- Data Cleaning
- Partitioned Parquet Dataset
- Snappy Compression
- ClickHouse MergeTree Storage
- SQL Analytics
- Benchmarking
- Dockerized Deployment

---

# Data Model

| Column | Type |
|---------|------|
| tconst | String |
| primaryTitle | String |
| originalTitle | String |
| movieYear | Int32 |
| runtimeMinutes | Nullable(Int32) |
| genres | String |
| averageRating | Nullable(Float64) |
| numVotes | Nullable(Int32) |

> **Note:** The dataset is partitioned on disk by `startYear`, while the analytics table stores the year in the `movieYear` column. This avoids losing the partition column when writing Parquet files with Spark.

---

# Future Improvements

- Incremental ETL
- Apache Airflow Orchestration
- Data Quality Validation
- CI/CD Pipeline
- Kubernetes Deployment
- Cloud Storage Integration

---

# Author

**Deepak Palanisamy**