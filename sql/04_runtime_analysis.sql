SELECT
    ROUND(AVG(runtimeMinutes),2) AS avg_runtime,
    MIN(runtimeMinutes) AS shortest_movie,
    MAX(runtimeMinutes) AS longest_movie
FROM movies
WHERE runtimeMinutes IS NOT NULL;