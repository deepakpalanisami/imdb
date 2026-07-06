DROP TABLE IF EXISTS movies;

CREATE TABLE movies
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
ENGINE = MergeTree
ORDER BY (movieYear, tconst);