import duckdb

con = duckdb.connect("imdb.duckdb")

con.execute("""
CREATE OR REPLACE TABLE movies AS
SELECT *
FROM read_parquet('data/processed/imdb_movies/**/*.parquet', hive_partitioning = true);
""")

count = con.execute("SELECT COUNT(*) FROM movies").fetchone()[0]

print(f"Loaded {count:,} records into DuckDB")

print("\nTop 10 Movies by Rating")

print(
    con.execute("""
    SELECT
        primaryTitle,
        startYear,
        averageRating,
        numVotes
    FROM movies
    WHERE averageRating IS NOT NULL
    ORDER BY averageRating DESC, numVotes DESC
    LIMIT 10
    """).fetchdf()
)

con.close()