import os, sys
import pyspark
os.environ["PYSPARK_PYTHON"] = sys.executable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, LongType

KAFKA_SERVERS = "localhost:9092"
TOPIC = "amazon-reviews"
NEO4J_URL = "bolt://localhost:7687"
NEO4J_USER = os.environ.get("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = "password123"   # la contraseña NO va en el código

spark = (
    SparkSession.builder
    .appName("amazon-reviews-streaming")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.jars.packages",
    f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__},"
    "org.neo4j:neo4j-connector-apache-spark_2.13:6.0.0_for_spark_4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Mismo esquema de la Parte I
schema = StructType([
    StructField("overall", DoubleType()),
    StructField("verified", BooleanType()),
    StructField("reviewerID", StringType()),
    StructField("asin", StringType()),
    StructField("unixReviewTime", LongType()),
])

# 1. Leer el stream de Kafka
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

# 2. Parsear JSON
parsed = (
    raw.selectExpr("CAST(value AS STRING) AS json_str", "timestamp AS kafka_ts")
       .withColumn("data", F.from_json("json_str", schema))
       .select("kafka_ts", "data.*")
)

# 3. Limpieza + columnas derivadas (igual que la Parte I)
reviews = (
    parsed
    .dropna(subset=["overall", "asin", "reviewerID", "unixReviewTime"])
    .withColumn("review_date", F.from_unixtime("unixReviewTime").cast("date"))
    .withColumn("sentiment",
        F.when(F.col("overall") >= 4, "positive")
         .when(F.col("overall") <= 2, "negative")
         .otherwise("neutral"))
)

# 4. Escribir cada micro-batch a Neo4j
def write_to_neo4j(batch_df, batch_id):
    batch_df = batch_df.dropDuplicates(["reviewerID", "asin", "unixReviewTime"])
    n = batch_df.count()
    print(f"Micro-batch {batch_id}: {n} reseñas -> Neo4j")
    if n == 0:
        return
    (batch_df.write
        .format("org.neo4j.spark.DataSource")
        .mode("Overwrite")
        .option("url", NEO4J_URL)
        .option("authentication.basic.username", NEO4J_USER)
        .option("authentication.basic.password", NEO4J_PASSWORD)
        .option("relationship", "REVIEWED")
        .option("relationship.save.strategy", "keys")
        .option("relationship.source.labels", ":Reviewer")
        .option("relationship.source.save.mode", "Overwrite")
        .option("relationship.source.node.keys", "reviewerID")
        .option("relationship.target.labels", ":Product")
        .option("relationship.target.save.mode", "Overwrite")
        .option("relationship.target.node.keys", "asin")
        .option("relationship.properties", "overall,sentiment,review_date,verified")
        .save())

query = (
    reviews.writeStream
    .foreachBatch(write_to_neo4j)
    .option("checkpointLocation", "/tmp/reviews_neo4j_checkpoint")
    .trigger(processingTime="10 seconds")
    .start()
)

# 5. Agregación con ventana de tiempo + watermark
windowed = (
    reviews
    .withWatermark("kafka_ts", "1 minute")
    .groupBy(F.window("kafka_ts", "1 minute"), "sentiment")
    .agg(
        F.count("*").alias("num_reviews"),
        F.round(F.avg("overall"), 2).alias("avg_rating"),
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "sentiment", "num_reviews", "avg_rating",
    )
)

query_window = (
    windowed.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/reviews_window_checkpoint")
    .trigger(processingTime="10 seconds")
    .start()
)

spark.streams.awaitAnyTermination()