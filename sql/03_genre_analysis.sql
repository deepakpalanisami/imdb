SELECT
    genres,
    COUNT(*) AS movies,
    ROUND(AVG(averageRating),2) AS avg_rating
FROM movies
WHERE genres IS NOT NULL
GROUP BY genres
ORDER BY movies DESC
LIMIT 20;