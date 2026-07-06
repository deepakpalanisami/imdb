from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Schema Check")
    .getOrCreate()
)

df = spark.read.parquet("data/processed/imdb_movies/startYear=1997")

df.printSchema()

spark.stop()