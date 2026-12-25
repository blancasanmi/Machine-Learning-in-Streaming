from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression

spark = SparkSession.builder.appName("train").getOrCreate()
df = spark.read.csv("/app/data/creditcard.csv", header=True, inferSchema=True)

features = [f"V{i}" for i in range(1, 29)] + ["Amount"]    # one more useful column

assembler = VectorAssembler(inputCols=features, outputCol="features")
lr = LogisticRegression(featuresCol="features", labelCol="Class")    # what do we predict?

model = Pipeline(stages=[assembler, lr]).fit(df)
model.write().overwrite().save("/app/models/fraud_model")
print("Model saved!")