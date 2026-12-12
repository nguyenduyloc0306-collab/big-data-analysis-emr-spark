import sys
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("sales-by-category").getOrCreate()
df = spark.read.csv(sys.argv[1], header=True, inferSchema=True)
result = (df.groupBy("category")
            .agg(F.count("*").alias("orders"),
                 F.sum(F.col("quantity") * F.col("unit_price")).alias("revenue"))
            .orderBy(F.desc("revenue")))
result.write.mode("overwrite").option("header", True).csv(sys.argv[2])
spark.stop()
