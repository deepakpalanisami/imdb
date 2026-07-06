# IMDb Analytics Pipeline

## Overview

This project builds an end-to-end analytics pipeline using PySpark and DuckDB.

The pipeline ingests raw IMDb TSV datasets, performs data cleaning and transformation, generates partitioned Parquet files, and enables analytical SQL queries through DuckDB.

---

## Architecture

```
IMDb TSV Files
        │
        ▼
PySpark ETL
        │
        ▼
Data Cleaning
        │
        ▼
Movie Analytics Dataset
        │
        ▼
Partitioned Parquet (Snappy)
        │
        ▼
DuckDB
        │
        ▼
SQL Analytics
```

---

## Project Structure

```
imdb/
│
├── data/
│   ├── raw/
│   └── processed/
│
├── scripts/
│   ├── etl_job.py
│   ├── load_to_duckdb.py
│   └── query_duckdb.py
│
├── sql/
│   ├── 01_top_movies.sql
│   ├── 02_movies_per_year.sql
│   ├── 03_genre_analysis.sql
│   ├── 04_runtime_analysis.sql
│   └── 05_top_voted.sql
│
├── requirements.txt
├── docker-compose.yml
└── README.md
```

---

## Technologies Used

- Python
- PySpark
- DuckDB
- Parquet
- SQL

---

## ETL Process

1. Read IMDb TSV datasets
2. Filter movie records
3. Join movie metadata with ratings
4. Handle missing values (`\N`)
5. Convert columns to appropriate data types
6. Generate partitioned Snappy-compressed Parquet files

---

## Design Decisions

### Why PySpark?

- Distributed processing
- Scalable ETL
- Handles large datasets efficiently

### Why Parquet?

- Columnar storage
- Compression
- Predicate pushdown
- Faster analytical queries

### Why partition by `startYear`?

Many analytical queries filter by release year.

Partitioning by `startYear` enables partition pruning and reduces the amount of data scanned.

### Why DuckDB?

DuckDB is a modern OLAP database capable of reading Parquet files directly.

It provides excellent analytical query performance while requiring minimal setup.

---

## Data Quality

IMDb datasets use `\N` to represent missing values.

During ETL these values are converted to NULL before type casting.

---

## Sample Analytical Queries

- Top Rated Movies
- Movies Released Per Year
- Genre Analysis
- Runtime Statistics
- Most Voted Movies

---

## Running the Project

### Install dependencies

```bash
pip install -r requirements.txt
```

### Generate Parquet

```bash
python scripts/etl_job.py
```

### Load into DuckDB

```bash
python scripts/load_to_duckdb.py
```

### Execute sample query

```bash
python scripts/query_duckdb.py
```

---

## Output

- Partitioned Snappy Parquet Dataset
- DuckDB Analytical Database
- SQL Query Collection