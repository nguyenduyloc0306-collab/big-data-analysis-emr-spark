"""
property_sales.py - Thống kê giao dịch bất động sản NYC theo quận (borough).

Đầu vào : nyc-rolling-sales.csv (Kaggle: new-york-city/nyc-property-sales, ~84.5 nghìn dòng)
Đầu ra  : 1 file CSV, mỗi quận 1 dòng:
          borough_code, borough, total_transactions, priced_transactions,
          avg_sale_price, median_sale_price, max_sale_price

Cách tính:
  - total_transactions  : mọi dòng của quận (kể cả dòng không có giá).
  - priced_transactions : số dòng có giá bán hợp lệ (giá > --min-price, mặc định 0).
  - avg_sale_price      : giá trung bình trên các dòng hợp lệ.
  Cột SALE PRICE là chuỗi; giá trị " -  " (không có giá) và 0 (chuyển nhượng không
  tiền) bị loại. Cùng quy tắc với job_nyc.py: mọi giao dịch có giá > 0 đều được tính,
  kể cả giá tượng trưng (1 USD, 10 USD). Muốn loại giá tượng trưng, chạy với
  --min-price 999 (chỉ tính giá >= 1000)

Ví dụ:
  spark-submit property_sales.py s3://BUCKET/input/nyc-rolling-sales.csv s3://BUCKET/output/property_run1/
  spark-submit property_sales.py <input> <output> --min-price 999
"""
import argparse

from pyspark.sql import SparkSession, functions as F

BOROUGHS = {1: "Manhattan", 2: "Bronx", 3: "Brooklyn", 4: "Queens", 5: "Staten Island"}


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("input", help="đường dẫn file nyc-rolling-sales.csv")
    p.add_argument("output", help="thư mục ghi kết quả CSV")
    p.add_argument("--min-price", type=float, default=0,
                   help="chỉ tính giao dịch có giá LỚN HƠN giá trị này (mặc định 0, giống job_nyc.py)")
    return p.parse_args()


def main():
    args = parse_args()
    spark = SparkSession.builder.appName("nyc-property-sales-by-borough").getOrCreate()

    # Đọc tất cả cột dạng chuỗi (không inferSchema) rồi tự ép kiểu có kiểm tra.
    df = spark.read.csv(args.input, header=True)

    borough_txt = F.trim(F.col("BOROUGH"))
    price_txt = F.trim(F.col("SALE PRICE"))

    # when(...) chỉ cast khi chuỗi toàn số; còn lại (" - ") thành null.
    # Cách này không phụ thuộc chế độ ANSI của Spark.
    borough_code = F.when(borough_txt.rlike(r"^[0-9]+$"), borough_txt.cast("int"))
    price = F.when(price_txt.rlike(r"^[0-9]+(\.[0-9]+)?$"), price_txt.cast("double"))

    name_map = F.create_map(*[x for k, v in BOROUGHS.items() for x in (F.lit(k), F.lit(v))])

    clean = (df.select(borough_code.alias("borough_code"), price.alias("price"))
               .withColumn("borough", name_map[F.col("borough_code")]))

    valid_price = F.col("price") > args.min_price
    result = (clean.groupBy("borough_code", "borough")
              .agg(F.count("*").alias("total_transactions"),
                   F.sum(F.when(valid_price, 1).otherwise(0)).alias("priced_transactions"),
                   F.round(F.avg(F.when(valid_price, F.col("price"))), 2).alias("avg_sale_price"),
                   F.round(F.percentile_approx(F.when(valid_price, F.col("price")), 0.5), 2)
                       .alias("median_sale_price"),
                   F.max(F.when(valid_price, F.col("price"))).cast("long").alias("max_sale_price"))
              .orderBy("borough_code"))

    result.show(truncate=False)
    (result.coalesce(1).write.mode("overwrite").option("header", True).csv(args.output))
    spark.stop()


if __name__ == "__main__":
    main()
