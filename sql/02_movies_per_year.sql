SELECT
    startYear,
    COUNT(*) AS total_movies
FROM movies
GROUP BY startYear
ORDER BY startYear;