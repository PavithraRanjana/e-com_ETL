import argparse
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def build_spark(app_name: str) -> SparkSession:
    endpoint = os.environ["S3_ENDPOINT_URL"]
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-005")

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.checksum.generation", "false")
        .config("spark.hadoop.fs.s3a.checksum.validation", "false")
        .getOrCreate()
    )


def build_brand_summary(day_df):
    return (
        day_df.groupBy("brand")
        .agg(
            F.count("*").alias("total_products"),
            F.sum(F.when(F.col("in_stock") == True, 1).otherwise(0)).alias("in_stock_count"),
            F.sum(F.when(F.col("in_stock") == False, 1).otherwise(0)).alias("out_of_stock_count"),
            F.sum(F.when(F.col("low_stock_qty").isNotNull(), 1).otherwise(0)).alias(
                "low_stock_count"
            ),
            F.sum(F.when(F.col("is_discounted") == True, 1).otherwise(0)).alias("discounted_count"),
            F.round(F.avg("price_current_lkr"), 2).alias("avg_price_lkr"),
            F.min("price_current_lkr").alias("min_price_lkr"),
            F.max("price_current_lkr").alias("max_price_lkr"),
            F.round(F.avg("discount_pct"), 2).alias("avg_discount_pct"),
            F.round(F.avg("rating"), 2).alias("avg_rating"),
        )
        .orderBy(F.col("total_products").desc(), F.col("brand").asc())
    )


def build_category_summary(day_df):
    return (
        day_df.groupBy("category")
        .agg(
            F.count("*").alias("total_products"),
            F.sum(F.when(F.col("in_stock") == True, 1).otherwise(0)).alias("in_stock_count"),
            F.sum(F.when(F.col("is_discounted") == True, 1).otherwise(0)).alias("discounted_count"),
            F.round(F.avg("price_current_lkr"), 2).alias("avg_price_lkr"),
            F.round(F.percentile_approx("price_current_lkr", 0.5), 2).alias("median_price_lkr"),
            F.min("price_current_lkr").alias("min_price_lkr"),
            F.max("price_current_lkr").alias("max_price_lkr"),
            F.round(F.avg("discount_pct"), 2).alias("avg_discount_pct"),
        )
        .orderBy(F.col("total_products").desc(), F.col("category").asc())
    )


def build_price_movements(all_silver_df, run_date: str):
    history_window = Window.partitionBy("product_id").orderBy(F.col("scraped_date").asc())

    with_lag = (
        all_silver_df.filter(F.col("scraped_date") <= run_date)
        .withColumn("prev_scraped_date", F.lag("scraped_date").over(history_window))
        .withColumn("prev_price_lkr", F.lag("price_current_lkr").over(history_window))
        .withColumn("prev_in_stock", F.lag("in_stock").over(history_window))
    )

    today_movements = with_lag.filter(F.col("scraped_date") == run_date)

    price_diff = F.round(F.col("price_current_lkr") - F.col("prev_price_lkr"), 2)
    price_change_pct = F.when(
        F.col("prev_price_lkr").isNotNull() & (F.col("prev_price_lkr") > 0),
        F.round((price_diff / F.col("prev_price_lkr")) * 100, 2),
    ).otherwise(F.lit(None).cast("double"))

    status_change = (
        F.when(F.col("prev_price_lkr").isNull(), F.lit("NEW_LISTING"))
        .when(F.col("price_current_lkr") < F.col("prev_price_lkr"), F.lit("PRICE_DROP"))
        .when(F.col("price_current_lkr") > F.col("prev_price_lkr"), F.lit("PRICE_INCREASE"))
        .when((F.col("prev_in_stock") == False) & (F.col("in_stock") == True), F.lit("RESTOCKED"))
        .when(
            (F.col("prev_in_stock") == True) & (F.col("in_stock") == False),
            F.lit("WENT_OUT_OF_STOCK"),
        )
        .otherwise(F.lit("UNCHANGED"))
    )

    return today_movements.select(
        "product_id",
        "title",
        "brand",
        "category",
        "price_current_lkr",
        "prev_price_lkr",
        price_diff.alias("price_diff_lkr"),
        price_change_pct.alias("price_change_pct"),
        "in_stock",
        "prev_in_stock",
        status_change.alias("status_change"),
        "prev_scraped_date",
        "product_url",
    )


def main():
    parser = argparse.ArgumentParser(description="SimplyTek Silver Parquet -> Gold Analytics")
    parser.add_argument(
        "--date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        help="Partition date to aggregate (YYYY-MM-DD)",
    )
    args = parser.parse_args()
    run_date = args.date

    bucket = os.environ["S3_BUCKET_NAME"]
    silver_root = f"s3a://{bucket}/silver/simplytek/"
    gold_base = f"s3a://{bucket}/gold/simplytek"

    spark = build_spark(f"simplytek_silver_to_gold_{run_date}")
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"Reading Silver Parquet dataset: {silver_root}")
        all_silver_df = spark.read.parquet(silver_root).withColumn(
            "scraped_date", F.col("scraped_date").cast("string")
        )
        all_silver_df.cache()

        day_df = all_silver_df.filter(F.col("scraped_date") == run_date)
        record_count = day_df.count()
        if record_count == 0:
            raise ValueError(f"No Silver records found for scraped_date={run_date}")

        brand_gold = build_brand_summary(day_df)
        category_gold = build_category_summary(day_df)
        movements_gold = build_price_movements(all_silver_df, run_date)

        print(f"\n--- Brand Summary ({run_date}) ---")
        brand_gold.show(35, truncate=False)

        print(f"--- Category Summary ({run_date}) ---")
        category_gold.show(20, truncate=False)

        print(f"--- Price & Stock Movements ({run_date}) ---")
        movements_gold.groupBy("status_change").count().show(truncate=False)

        outputs = {
            "brand_daily_summary": brand_gold,
            "category_daily_summary": category_gold,
            "product_price_movements": movements_gold,
        }

        for table_name, df in outputs.items():
            out_path = f"{gold_base}/{table_name}/scraped_date={run_date}/"
            df.coalesce(1).write.mode("overwrite").parquet(out_path)
            print(f"Wrote Gold Parquet -> {out_path}")

        all_silver_df.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()