from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
import os
import logging

# =============================================================================
# Configuration
# =============================================================================

RAW_DATA = "data/raw"
OUTPUT_DATA = "data/processed/imdb_movies"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("IMDbPipeline")


# =============================================================================
# Spark Session
# =============================================================================

def create_spark_session():
    """
    Create Spark Session.
    """

    spark = (
        SparkSession.builder
        .appName("IMDb Lakehouse Pipeline")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info("Spark Session Created")

    return spark


# =============================================================================
# Read Input Files
# =============================================================================

def read_title_basics(spark):
    """
    Read IMDb title.basics.tsv
    """

    logger.info("Reading title.basics.tsv")

    df = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .csv(os.path.join(RAW_DATA, "title.basics.tsv"))
    )

    logger.info(f"title.basics rows : {df.count():,}")

    return df


def read_title_ratings(spark):
    """
    Read IMDb title.ratings.tsv
    """

    logger.info("Reading title.ratings.tsv")

    df = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .csv(os.path.join(RAW_DATA, "title.ratings.tsv"))
    )

    logger.info(f"title.ratings rows : {df.count():,}")

    return df


# =============================================================================
# Prepare Movie Dataset
# =============================================================================

def prepare_movies(df):
    """
    Filter only movies and keep required columns.
    """

    logger.info("Preparing movie dataset")

    movie_df = (
        df
        .filter(col("titleType") == "movie")
        .select(
            "tconst",
            "primaryTitle",
            "originalTitle",
            col("startYear").alias("movieYear"),
            "runtimeMinutes",
            "genres"
        )
    )

    logger.info(f"Movies : {movie_df.count():,}")

    return movie_df


# =============================================================================
# Prepare Ratings Dataset
# =============================================================================

def prepare_ratings(df):
    """
    Select required rating columns.
    """

    logger.info("Preparing ratings dataset")

    rating_df = (
        df
        .select(
            "tconst",
            "averageRating",
            "numVotes"
        )
    )

    return rating_df

# =============================================================================
# Join Data
# =============================================================================

def join_data(movie_df, rating_df):
    """
    Join movies with ratings.
    """

    logger.info("Joining movie and rating datasets")

    df = (
        movie_df
        .join(
            rating_df,
            on="tconst",
            how="left"
        )
    )

    logger.info(f"Joined Records : {df.count():,}")

    return df


# =============================================================================
# Clean & Cast
# =============================================================================

def clean_data(df):
    """
    Clean null values and cast columns.
    """

    logger.info("Cleaning dataset")

    df = (
        df
        .withColumn(
            "movieYear",
            when(col("movieYear") == "\\N", None)
            .otherwise(col("movieYear"))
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

    df = df.dropna(
        subset=["primaryTitle", "movieYear"]
    )

    logger.info(f"Clean Records : {df.count():,}")

    return df


# =============================================================================
# Write Output
# =============================================================================


def write_parquet(df):

    logger.info("Writing Parquet files")

    df_to_write = (
        df
        .withColumn("startYear", col("movieYear"))
    )

    (
        df_to_write.write
        .mode("overwrite")
        .partitionBy("startYear")
        .option("compression", "snappy")
        .parquet(OUTPUT_DATA)
    )

    logger.info(f"Parquet written to {OUTPUT_DATA}")

# =============================================================================
# Main
# =============================================================================

def main():

    logger.info("=" * 60)
    logger.info("IMDb Lakehouse ETL Started")
    logger.info("=" * 60)

    spark = create_spark_session()

    # -------------------------------------------------------------------------
    # Read Data
    # -------------------------------------------------------------------------

    title_basics = read_title_basics(spark)
    title_ratings = read_title_ratings(spark)

    # -------------------------------------------------------------------------
    # Prepare Data
    # -------------------------------------------------------------------------

    movies = prepare_movies(title_basics)
    ratings = prepare_ratings(title_ratings)

    # -------------------------------------------------------------------------
    # Join
    # -------------------------------------------------------------------------

    movie_df = join_data(
        movies,
        ratings
    )

    # -------------------------------------------------------------------------
    # Clean
    # -------------------------------------------------------------------------

    movie_df = clean_data(movie_df)

    # -------------------------------------------------------------------------
    # Preview
    # -------------------------------------------------------------------------

    print("\n")
    print("=" * 60)
    print("Final Dataset Schema")
    print("=" * 60)

    movie_df.printSchema()

    print("\n")
    print("=" * 60)
    print("Sample Records")
    print("=" * 60)

    movie_df.show(
        10,
        truncate=False
    )

    record_count = movie_df.count()

    logger.info(f"Final Record Count : {record_count:,}")

    # -------------------------------------------------------------------------
    # Write Output
    # -------------------------------------------------------------------------

    write_parquet(movie_df)

    logger.info("=" * 60)
    logger.info("ETL Completed Successfully")
    logger.info("=" * 60)

    spark.stop()


# =============================================================================
# Entry Point
# =============================================================================

if __name__ == "__main__":
    main()