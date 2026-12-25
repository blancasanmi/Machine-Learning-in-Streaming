#Write your schema inference code here

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, DoubleType
from pyspark.ml import PipelineModel

spark = SparkSession.builder.appName("inference").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

kafka_bootstrap_servers = "kafka:29092"
kafka_topic = "raw_topic"

raw = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
    .option("subscribe", kafka_topic)
    .option("startingOffsets", "earliest")
    .load())

columns = ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount", "Class"]
schema = StructType([StructField(c, DoubleType()) for c in columns])
events = raw.select(from_json(col("value").cast("string"), schema).alias("e")).select("e.*")

model = PipelineModel.load("/app/models/fraud_model")
predictions = model.transform(events)

query = (predictions.select("Time", "Amount", "Class", "prediction")
    .writeStream.format("console")
    .outputMode("append").start())

query.awaitTermination()