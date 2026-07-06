from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
import os
import logging

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------

RAW_DATA = "data/raw"
OUTPUT_DATA = "data/processed/imdb_movies"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# -----------------------------------------------------------------------------
# Spark Session
# -----------------------------------------------------------------------------

def create_spark_session():
    spark = (
        SparkSession.builder
        .appName("IMDb Lakehouse Pipeline")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark


# -----------------------------------------------------------------------------
# Read Input Files
# -----------------------------------------------------------------------------

def read_data(spark):

    logger.info("Reading IMDb datasets...")

    basics = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .csv(os.path.join(RAW_DATA, "title.basics.tsv"))
    )

    ratings = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .csv(os.path.join(RAW_DATA, "title.ratings.tsv"))
    )

    logger.info(f"Basics Records : {basics.count():,}")
    logger.info(f"Ratings Records : {ratings.count():,}")

    return basics, ratings


# -----------------------------------------------------------------------------
# Transform Data
# -----------------------------------------------------------------------------

def transform_data(basics, ratings):

    movies = (
        basics
        .filter(col("titleType") == "movie")
        .select(
            "tconst",
            "primaryTitle",
            "originalTitle",
            "startYear",
            "runtimeMinutes",
            "genres"
        )
    )

    movie_df = movies.join(
        ratings,
        on="tconst",
        how="left"
    )

    movie_df = (
        movie_df
        .withColumn(
            "startYear",
            when(col("startYear") == "\\N", None)
            .otherwise(col("startYear"))
            .cast("int")
        )
        .withColumn(
            "runtimeMinutes",
            when(col("runtimeMinutes") == "\\N", None)
            .otherwise(col("runtimeMinutes"))
            .cast("int")
        )
        .withColumn(
            "averageRating",
            when(col("averageRating") == "\\N", None)
            .otherwise(col("averageRating"))
            .cast("double")
        )
        .withColumn(
            "numVotes",
            when(col("numVotes") == "\\N", None)
            .otherwise(col("numVotes"))
            .cast("int")
        )
    )

    movie_df = movie_df.dropna(
        subset=["primaryTitle", "startYear"]
    )

    return movie_df


# -----------------------------------------------------------------------------
# Write Output
# -----------------------------------------------------------------------------

def write_parquet(df):

    (
        df.write
        .mode("overwrite")
        .partitionBy("startYear")
        .option("compression", "snappy")
        .parquet(OUTPUT_DATA)
    )

    logger.info(f"Parquet successfully written to {OUTPUT_DATA}")


# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------

def main():

    spark = create_spark_session()

    basics, ratings = read_data(spark)

    movie_df = transform_data(basics, ratings)

    print("\nFinal Dataset Schema\n")
    movie_df.printSchema()

    print("\nSample Records\n")
    movie_df.show(10, truncate=False)

    logger.info(f"Final Record Count : {movie_df.count():,}")

    write_parquet(movie_df)

    spark.stop()


if __name__ == "__main__":
    main()