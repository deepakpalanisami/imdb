import subprocess

CLICKHOUSE_CLIENT = [
    "docker",
    "exec",
    "-i",
    "clickhouse",
    "clickhouse-client"
]


def run_query(query):
    result = subprocess.run(
        CLICKHOUSE_CLIENT,
        input=query,
        text=True,
        capture_output=True
    )

    if result.returncode != 0:
        raise Exception(result.stderr)

    return result.stdout


print("=" * 60)
print("Creating Database...")
print("=" * 60)

run_query("""
CREATE DATABASE IF NOT EXISTS imdb;
""")

print("Database created.")

print("=" * 60)
print("Creating Table...")
print("=" * 60)

# Drop table to make the load idempotent
run_query("""
DROP TABLE IF EXISTS imdb.movies;
""")

run_query("""
CREATE TABLE imdb.movies
(
    tconst String,
    primaryTitle String,
    originalTitle String,
    movieYear Int32,
    runtimeMinutes Nullable(Int32),
    genres String,
    averageRating Nullable(Float64),
    numVotes Nullable(Int32)
)
ENGINE = MergeTree()
ORDER BY (movieYear, tconst);
""")

print("Table created.")

print("=" * 60)
print("Loading Parquet Files...")
print("=" * 60)

run_query("""
INSERT INTO imdb.movies
SELECT *
FROM file(
    'imdb_movies/imdb_movies/*/*.parquet',
    Parquet
);
""")

count = run_query("""
SELECT COUNT(*)
FROM imdb.movies;
""")

print("=" * 60)
print(f"Rows Loaded : {count.strip()}")
print("=" * 60)
print("Load completed successfully!")
print("=" * 60)