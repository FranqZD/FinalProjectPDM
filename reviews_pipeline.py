import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, LongType
from pyspark.sql.functions import col, from_unixtime, year, when, count, avg, round as sround


INPUT_PATH = "s3://amazon-reviews-project-307424163903-us-east-1-an/raw/reviews/"
OUTPUT_PATH = "s3://amazon-reviews-project-307424163903-us-east-1-an/output/reviews_agg/"

spark = SparkSession.builder.appName("amazon-reviews-pipeline").getOrCreate()

schema = StructType([
    StructField("overall", DoubleType()),
    StructField("verified", BooleanType()),
    StructField("reviewerID", StringType()),
    StructField("asin", StringType()),
    StructField("unixReviewTime", LongType()),
])
df_raw = spark.read.schema(schema).json(INPUT_PATH)

# Transformación 1: limpieza
df_clean = (
    df_raw
    .dropna(subset=["overall", "asin", "reviewerID", "unixReviewTime"])
    .dropDuplicates(["reviewerID", "asin", "unixReviewTime"])
)

# Transformación 2: columnas derivadas
df_derived = (
    df_clean
    .withColumn("review_date", from_unixtime(col("unixReviewTime")).cast("date"))
    .withColumn("review_year", year(col("review_date")))
    .withColumn("sentiment",
        when(col("overall") >= 4, "positive")
        .when(col("overall") <= 2, "negative")
        .otherwise("neutral"))
)

# Transformación 3: agregación
df_agg = (
    df_derived
    .groupBy("asin", "review_year")
    .agg(
        count("*").alias("num_reviews"),
        sround(avg("overall"), 2).alias("avg_rating"),
        count(when(col("sentiment") == "positive", 1)).alias("positive_reviews"),
    )
)

# Sección 3: persistencia en Parquet
df_agg.write.mode("overwrite").partitionBy("review_year").parquet(OUTPUT_PATH)

spark.stop()
