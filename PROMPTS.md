# AI Prompts Used During Development

This document contains selected AI prompts used while building the IMDb Lakehouse Pipeline.

---

## Project Design

Design a PySpark-based ETL pipeline that reads IMDb TSV files, transforms movie data, and stores it as partitioned Parquet files for analytics.

---

## Data Cleaning

Convert IMDb \N values to NULL and cast numeric columns to appropriate Spark data types.

---

## PySpark Transformations

Write a clean, modular PySpark ETL pipeline using reusable functions for reading, transforming, and writing data.

---

## Partitioning Strategy

Partition the output Parquet dataset by movie release year using Snappy compression.

---

## ClickHouse Integration

Generate ClickHouse DDL for storing movie analytics using the MergeTree engine.

---

## Loading Data

Create a Python script that loads partitioned Parquet files into ClickHouse.

---

## Analytics

Generate SQL queries to answer:

- Top Rated Movies
- Movies Released Per Year
- Most Common Genres

---

## Benchmarking

Create a benchmark script to measure ClickHouse query execution time.

---

## Documentation

Generate a professional README including architecture, setup instructions, execution steps, and project structure.

---

## Debugging

Debug issues related to:

- Spark partition columns
- ClickHouse authentication
- Docker configuration
- Parquet schema
- SQL query compatibility

---

## Final Refactoring

Refactor the project into a modular structure suitable for a production-style data engineering portfolio project.