import time
import clickhouse_connect

client = clickhouse_connect.get_client(
    host="localhost",
    port=8123,
    username="default",
    password="password",
    database="imdb"
)

queries = {
    "Top Rated Movies": """
        SELECT
            primaryTitle,
            movieYear,
            averageRating,
            numVotes
        FROM movies
        WHERE averageRating IS NOT NULL
          AND numVotes > 10000
        ORDER BY averageRating DESC,
                 numVotes DESC
        LIMIT 10
    """,

    "Movies Per Year": """
        SELECT
            movieYear,
            COUNT(*)
        FROM movies
        GROUP BY movieYear
        ORDER BY movieYear
    """,

    "Top Genres": """
        SELECT
            genres,
            COUNT(*)
        FROM movies
        GROUP BY genres
        ORDER BY COUNT(*) DESC
        LIMIT 10
    """
}

print("=" * 60)
print("ClickHouse Benchmark")
print("=" * 60)

for name, query in queries.items():

    start = time.perf_counter()

    client.query(query)

    end = time.perf_counter()

    print(f"{name:<25} {(end-start):.4f} sec")