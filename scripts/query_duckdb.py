import duckdb

con = duckdb.connect("imdb.duckdb")

print("=" * 60)
print("Top Rated Movies")
print("=" * 60)

print(
    con.execute("""
    SELECT
        primaryTitle,
        startYear,
        averageRating,
        numVotes
    FROM movies
    WHERE averageRating IS NOT NULL
      AND numVotes > 10000
    ORDER BY averageRating DESC,
             numVotes DESC
    LIMIT 10;
    """).fetchdf()
)

con.close()