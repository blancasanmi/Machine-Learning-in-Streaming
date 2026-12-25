#Write your anomaly detection code here

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, mean, stddev, abs as sabs
from pyspark.sql.types import StructType, StructField, DoubleType

spark = SparkSession.builder.appName("anomaly").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

history = spark.read.csv("/app/data/creditcard.csv", header=True, inferSchema=True)
stats = history.select(mean("Amount").alias("avg"), stddev("Amount").alias("std")).first()

# 2. Read the stream: copy `raw`, `columns`, `schema` and `events`
#    from stream_inference.py (and the two kafka_ variables)
raw = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "raw_topic")
    .option("startingOffsets", "earliest")
    .load())

schema = StructType([StructField(c, DoubleType()) for c in ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount", "Class"]])

events = raw.select(from_json(col("value").cast("string"), schema).alias("e")).select("e.*")

# 3. Score each event, keep only the strange ones
scored = events.withColumn("z_score", (col("Amount") - stats["avg"]) / stats["std"])
anomalies = scored.filter(sabs(col("z_score")) > 3)

# 4. Print
query = (anomalies.select("Time", "Amount", "z_score", "Class")
    .writeStream.format("console").outputMode("append").start())
query.awaitTermination()