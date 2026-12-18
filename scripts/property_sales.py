import argparse

from pyspark.sql import SparkSession, functions as F

BOROUGHS = {1: "Manhattan", 2: "Bronx", 3: "Brooklyn", 4: "Queens", 5: "Staten Island"}

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("input", help="đường dẫn file nyc-rolling-sales.csv")
    p.add_argument("output", help="thư mục ghi kết quả CSV")
    p.add_argument("--min-price", type=float, default=1000,
                   help="giá tối thiểu để tính là giao dịch có giá (mặc định 1000 USD)")
    return p.parse_args()


def main():
    args = parse_args()
    spark = SparkSession.builder.appName("nyc-property-sales-by-borough").getOrCreate()

    df = spark.read.csv(args.input, header=True)

    borough_txt = F.trim(F.col("BOROUGH"))
    price_txt = F.trim(F.col("SALE PRICE"))

    borough_code = F.when(borough_txt.rlike(r"^[0-9]+$"), borough_txt.cast("int"))
    price = F.when(price_txt.rlike(r"^[0-9]+(\.[0-9]+)?$"), price_txt.cast("double"))

    name_map = F.create_map(*[x for k, v in BOROUGHS.items() for x in (F.lit(k), F.lit(v))])

    clean = (df.select(borough_code.alias("borough_code"), price.alias("price"))
               .withColumn("borough", name_map[F.col("borough_code")]))

    valid_price = F.col("price") >= args.min_price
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
