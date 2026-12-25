import sys
from pyspark.sql import SparkSession, functions as F

input_path, output_path = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.appName("nyc-rolling-sales").getOrCreate()

# Đọc mọi cột dạng chuỗi vì SALE PRICE có giá trị "-"; try_cast đổi "-" thành null
df = spark.read.csv(input_path, header=True)
df = df.withColumn("price", F.expr("try_cast(trim(`SALE PRICE`) as bigint)"))

# 1. Chất lượng dữ liệu
quality = df.agg(
    F.count("*").alias("total_rows"),
    F.count(F.when(F.col("price").isNull(), 1)).alias("price_missing"),
    F.count(F.when(F.col("price") == 0, 1)).alias("price_zero"),
    F.count(F.when(F.col("price") > 0, 1)).alias("valid_sales"))
quality.coalesce(1).write.mode("overwrite").option("header", True).csv(output_path + "quality")

# 2. Thống kê theo quận, chỉ tính giao dịch có giá > 0
borough = (F.when(F.col("BOROUGH") == "1", "Manhattan")
            .when(F.col("BOROUGH") == "2", "Bronx")
            .when(F.col("BOROUGH") == "3", "Brooklyn")
            .when(F.col("BOROUGH") == "4", "Queens")
            .when(F.col("BOROUGH") == "5", "Staten Island"))
result = (df.filter(F.col("price") > 0)
            .groupBy(F.col("BOROUGH").alias("borough_code"), borough.alias("borough"))
            .agg(F.count("*").alias("sales"),
                 F.round(F.avg("price"), 2).alias("avg_price"),
                 F.sum("price").alias("total_value"))
            .orderBy("borough_code"))
result.coalesce(1).write.mode("overwrite").option("header", True).csv(output_path + "by_borough")
spark.stop()
