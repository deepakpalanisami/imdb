# IMDb Lakehouse Pipeline using PySpark & ClickHouse

A modern Data Engineering project that builds an analytical pipeline using PySpark, Parquet, Docker, and ClickHouse.

The project reads IMDb datasets, transforms them using PySpark, stores them as partitioned Parquet files, and loads them into ClickHouse for fast analytical queries.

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
- PySpark 4.0
- ClickHouse 24.8
- Docker & Docker Compose
- Parquet
- Pandas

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
│   └── 03_top_genres.sql
│
├── docker-compose.yml
├── requirements.txt
├── README.md
└── PROMPTS.md
```

---

# Dataset

Download IMDb datasets from

https://datasets.imdbws.com/

Required files

```
title.basics.tsv
title.ratings.tsv
```

Place them inside

```
data/raw/
```

---

# Setup

## Create Virtual Environment

```bash
python3 -m venv venv
```

Activate

macOS/Linux

```bash
source venv/bin/activate
```

Install dependencies

```bash
pip install -r requirements.txt
```

---

# Start ClickHouse

```bash
docker compose up -d
```

---

# Run ETL

```bash
python scripts/etl_job.py
```

This generates partitioned Parquet files under

```
data/processed/imdb_movies/
```

---

# Load into ClickHouse

```bash
python scripts/load_to_olap.py
```

---

# Run Analytical Queries

```bash
python scripts/query_olap.py
```

Example analyses

- Top Rated Movies
- Movies Released Per Year
- Most Common Genres

---

# Benchmark

```bash
python scripts/benchmark.py
```

Measures query execution time on ClickHouse.

---

# Features

- PySpark ETL Pipeline
- Partitioned Parquet Dataset
- Snappy Compression
- ClickHouse MergeTree Storage
- SQL Analytics
- Dockerized Environment
- Benchmarking

---

# Sample Queries

Top Rated Movies

```sql
SELECT
    primaryTitle,
    movieYear,
    averageRating,
    numVotes
FROM movies
WHERE averageRating IS NOT NULL
AND numVotes > 10000
ORDER BY averageRating DESC
LIMIT 10;
```

Movies Per Year

```sql
SELECT
    movieYear,
    COUNT(*)
FROM movies
GROUP BY movieYear
ORDER BY movieYear;
```

Top Genres

```sql
SELECT
    genres,
    COUNT(*)
FROM movies
GROUP BY genres
ORDER BY COUNT(*) DESC
LIMIT 10;
```

---

# Future Improvements

- Incremental ETL
- Airflow Orchestration
- Data Quality Checks
- CI/CD Pipeline
- Kubernetes Deployment
- Cloud Object Storage Integration

---

# Author

Deepak Palanisamy