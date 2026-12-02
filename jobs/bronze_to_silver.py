import argparse
import os
from datetime import datetime, timezone
from itertools import chain

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


BRAND_MAP = {
    "anker": "Anker",
    "soundcore": "Anker",
    "xiaomi": "Xiaomi",
    "mi": "Xiaomi",
    "redmi": "Xiaomi",
    "apple": "Apple",
    "samsung": "Samsung",
    "sony": "Sony",
    "jbl": "JBL",
    "ugreen": "UGREEN",
    "baseus": "Baseus",
    "aspor": "Aspor",
    "haylou": "Haylou",
    "soundpeats": "SoundPEATS",
    "tronsmart": "Tronsmart",
    "dji": "DJI",
    "cmf": "CMF by Nothing",
    "oneplus": "OnePlus",
    "marshall": "Marshall",
    "huawei": "Huawei",
    "sharge": "Sharge",
    "sandisk": "SanDisk",
    "amazon": "Amazon",
    "belkin": "Belkin",
    "70mai": "70mai",
    "google": "Google",
    "honor": "Honor",
    "amazfit": "Amazfit",
    "realme": "Realme",
    "noise": "Noise",
    "uiisii": "UiiSii",
    "simplytek": "SimplyTek",
}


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
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",)

        # Backblaze B2 compatibility with Hadoop 3.5 / AWS SDK v2
        .config("spark.hadoop.fs.s3a.checksum.generation", "false")
        .config("spark.hadoop.fs.s3a.checksum.validation", "false")
        .getOrCreate()
    )


def transform_bronze_to_silver(df):
    brand_mapping_expr = F.create_map([F.lit(x) for x in chain(*BRAND_MAP.items())])

    title_clean = F.trim(F.regexp_replace(F.col("title_raw").cast("string"), r"\s+", " "))
    title_lower = F.lower(title_clean)
    first_token = F.lower(F.split(title_clean, " ").getItem(0))

    price_current_str = F.col("price_current_raw").cast("string")
    price_original_str = F.col("price_original_raw").cast("string")
    discount_badge_str = F.col("discount_badge_raw").cast("string")
    stock_str = F.col("stock_status_raw").cast("string")
    stock_lower = F.lower(stock_str)

    price_current_lkr = F.regexp_replace(price_current_str, r"[^0-9.]", "").cast("double")
    price_original_lkr = F.regexp_replace(price_original_str, r"[^0-9.]", "").cast("double")

    discount_digits = F.regexp_extract(discount_badge_str, r"(\d+)", 1)
    low_stock_digits = F.regexp_extract(stock_lower, r"^(\d+)\s+in stock", 1)

    category_expr = (
        F.when(title_lower.rlike(r"neckband"), "Neckbands")
        .when(title_lower.rlike(r"earbud|airpod|earphone"), "Earbuds & Earphones")
        .when(title_lower.rlike(r"headphone|headset"), "Headphones")
        .when(title_lower.rlike(r"speaker|partybox|echo dot"), "Speakers")
        .when(title_lower.rlike(r"power\s*bank"), "Power Banks")
        .when(title_lower.rlike(r"charger|adapter"), "Chargers & Adapters")
        .when(title_lower.rlike(r"cable"), "Cables")
        .when(title_lower.rlike(r"watch|band|fitbit"), "Wearables")
        .when(title_lower.rlike(r"smartphone"), "Smartphones")
        .when(title_lower.rlike(r"gimbal"), "Gimbals")
        .when(title_lower.rlike(r"mic"), "Microphones")
        .when(title_lower.rlike(r"gift card"), "Gift Cards")
        .otherwise("Accessories")
    )

    cleaned = (
        df.withColumn("title", title_clean)
        .withColumn(
            "brand",
            F.coalesce(brand_mapping_expr[first_token], F.lit("Other")),
        )
        .withColumn("category", category_expr)
        .withColumn("price_current_lkr", price_current_lkr)
        .withColumn("price_original_lkr", price_original_lkr)
        .withColumn(
            "is_starting_price",
            F.coalesce(F.lower(price_current_str).startswith("from"), F.lit(False)),
        )
        .withColumn(
            "is_discounted",
            price_original_lkr.isNotNull() & (price_original_lkr > price_current_lkr),
        )
        .withColumn(
            "discount_amount_lkr",
            F.when(
                price_original_lkr.isNotNull() & (price_original_lkr > price_current_lkr),
                F.round(price_original_lkr - price_current_lkr, 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "discount_pct",
            F.when(discount_digits != "", discount_digits.cast("int")).otherwise(
                F.lit(None).cast("int")
            ),
        )
        .withColumn("rating", F.col("rating_raw").cast("double"))
        .withColumn(
            "in_stock",
            F.when(stock_str.isNull(), F.lit(None).cast("boolean")).otherwise(
                stock_lower.contains("in stock")
            ),
        )
        .withColumn(
            "low_stock_qty",
            F.when(low_stock_digits != "", low_stock_digits.cast("int")).otherwise(
                F.lit(None).cast("int")
            ),
        )
        .withColumn("colors", F.coalesce(F.col("colors_raw"), F.array().cast("array<string>")))
        .withColumn("color_count", F.size(F.col("colors")))
        .withColumn("scraped_at_utc", F.to_timestamp(F.col("scraped_at_utc")))
    )

    # Deduplicate by product_id, keeping the latest scrape timestamp if duplicates exist
    dedup_window = Window.partitionBy("product_id").orderBy(F.col("scraped_at_utc").desc())

    return (
        cleaned.filter(F.col("product_id").isNotNull() & F.col("price_current_lkr").isNotNull())
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .select(
            "source",
            "product_id",
            "product_handle",
            "title",
            "brand",
            "category",
            "price_current_lkr",
            "price_original_lkr",
            "is_starting_price",
            "is_discounted",
            "discount_amount_lkr",
            "discount_pct",
            "rating",
            "in_stock",
            "low_stock_qty",
            "colors",
            "color_count",
            "page",
            "product_url",
            "scraped_at_utc",
        )
    )


def main():
    parser = argparse.ArgumentParser(description="SimplyTek Bronze JSON -> Silver Parquet")
    parser.add_argument(
        "--date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        help="Partition date to process (YYYY-MM-DD)",
    )
    args = parser.parse_args()
    run_date = args.date

    bucket = os.environ["S3_BUCKET_NAME"]
    bronze_path = f"s3a://{bucket}/bronze/simplytek/scraped_date={run_date}/simplytek_raw_{run_date}.json"
    silver_path = f"s3a://{bucket}/silver/simplytek/scraped_date={run_date}/"

    spark = build_spark(f"simplytek_bronze_to_silver_{run_date}")
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"Reading Bronze JSON: {bronze_path}")
        # multiLine=true is required because the scraper writes a pretty-printed JSON array
        raw_df = spark.read.option("multiLine", "true").json(bronze_path)

        silver_df = transform_bronze_to_silver(raw_df)
        row_count = silver_df.count()
        print(f"Transformed {row_count} clean Silver records for {run_date}")

        silver_df.printSchema()
        silver_df.select(
            "brand",
            "category",
            "price_current_lkr",
            "discount_pct",
            "in_stock",
            "low_stock_qty",
        ).show(10, truncate=False)

        # Write directly to the date partition so re-runs overwrite only this day safely
        silver_df.coalesce(1).write.mode("overwrite").parquet(silver_path)
        print(f"Wrote Silver Parquet -> {silver_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()