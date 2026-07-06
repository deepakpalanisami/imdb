SELECT
    primaryTitle,
    numVotes
FROM movies
ORDER BY numVotes DESC
LIMIT 20;