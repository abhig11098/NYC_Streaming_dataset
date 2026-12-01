
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SparkCrashTest")
    .master("local[*]")
    .getOrCreate()
)

print("Spark session created successfully")

df = spark.createDataFrame(
    [(1, 100), (2, 200), (3, 300)],
    ["id", "amount"]
)

df.groupBy().sum("amount").show()

spark.stop()
print("Spark test completed successfully")
