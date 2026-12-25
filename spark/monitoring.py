#Write your monitoring code here 
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, sum as ssum
from pyspark.sql.types import StructType, StructField, DoubleType
from pyspark.ml import PipelineModel

spark = SparkSession.builder.appName("monitoring").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")    # faster on a small PC

# 1. Copy `raw` and `schema` from anomaly_detection.py
raw = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "raw_topic")
    .option("startingOffsets", "earliest")
    .load())

schema = StructType([StructField(c, DoubleType()) for c in ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount", "Class"]])

# 2. Unpack, keeping Kafka's arrival time, then predict
events = raw.select(from_json(col("value").cast("string"), schema).alias("e"), "timestamp").select("e.*", "timestamp")
predictions = PipelineModel.load("/app/models/fraud_model").transform(events)

# 3. Count TP, FP, FN, TN for each minute
real = col("Class") == 1
guess = col("prediction") == 1

def count_if(condition):
    return ssum(condition.cast("int"))

counts = predictions.groupBy(window("timestamp", "1 minute")).agg(
    count("*").alias("total"),
    count_if(real & guess).alias("TP"),
    count_if(~real & guess).alias("FP"),      # ~ means "not"
    count_if(real & ~guess).alias("FN"),
    count_if(~real & ~guess).alias("TN"))

# 4. Turn the counts into metrics
metrics = (counts
    .withColumn("accuracy", (col("TP") + col("TN")) / col("total"))
    .withColumn("precision", col("TP") / (col("TP") + col("FP")))
    .withColumn("recall", col("TP") / (col("TP") + col("FN")))
    .withColumn("f1", 2 * col("TP") / (2 * col("TP") + col("FP") + col("FN")))
    .orderBy("window"))

# 5. Print
query = (metrics.select("window.start", "total", "TP", "FP", "FN", "TN", "accuracy", "precision", "recall", "f1")
    .writeStream.format("console").outputMode("complete").option("truncate", False).start())
query.awaitTermination()