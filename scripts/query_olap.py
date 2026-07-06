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
            COUNT(*) AS total_movies
        FROM movies
        GROUP BY movieYear
        ORDER BY movieYear
    """,

    "Top Genres": """
        SELECT
            genres,
            COUNT(*) AS total_movies
        FROM movies
        GROUP BY genres
        ORDER BY total_movies DESC
        LIMIT 10
    """
}

for title, sql in queries.items():

    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)

    result = client.query(sql)

    for row in result.result_rows:
        print(row)