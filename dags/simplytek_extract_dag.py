import json
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

import boto3
import docker
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from bs4 import BeautifulSoup
from curl_cffi import requests as curl_requests

RAW_DIR = Path("/opt/airflow/data/raw")
BASE_URL = "https://www.simplytek.lk/collections/all"
SPARK_CONTAINER_NAME = "e-com_etl-spark"


def build_http_session() -> curl_requests.Session:
    session = curl_requests.Session(impersonate="chrome")
    session.headers.update({"Referer": "https://www.simplytek.lk/"})
    return session


def run_spark_job(script_path: str, run_date: str) -> None:
    client = docker.from_env()
    container = client.containers.get(SPARK_CONTAINER_NAME)

    cmd = [
        "/opt/spark/bin/spark-submit",
        "--master",
        "local[*]",
        script_path,
        "--date",
        run_date,
    ]

    exit_code, output = container.exec_run(cmd)
    logs = output.decode("utf-8", errors="replace")
    print(logs, flush=True)

    if exit_code != 0:
        raise AirflowException(
            f"Spark job {script_path} failed for {run_date} with exit code {exit_code}"
        )


@dag(
    dag_id="simplytek_bronze_extract",
    description="Daily SimplyTek Medallion ETL (Bronze JSON -> Silver & Gold Parquet)",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    default_args={
        "owner": "pavithra",
        "retries": 1,
        "retry_delay": timedelta(minutes=3),
    },
    tags=["simplytek", "medallion", "bronze", "silver", "gold"],
)
def simplytek_extract_pipeline():

    @task()
    def scrape_catalog(ds: str = None) -> str:
        RAW_DIR.mkdir(parents=True, exist_ok=True)
        products = []
        session = build_http_session()

        # Start with the first 3 pages while testing
        for page in range(1, 4):
            url = f"{BASE_URL}?page={page}"
            print(f"Requesting page {page}: {url}", flush=True)
            response = session.get(url, timeout=25)
            print(f"Page {page} -> HTTP {response.status_code}", flush=True)
            response.raise_for_status()

            soup = BeautifulSoup(response.text, "lxml")

            grid = soup.select_one("#product-grid") or soup
            cards = grid.select("product-card.product-card")

            for card in cards:
                title_el = card.select_one("a.product-card-title")
                title_text = title_el.get_text(" ", strip=True) if title_el else ""
                if not title_text:
                    continue

                compare_el = card.select_one("input.product-card-compare--checkbox")
                current_price_el = card.select_one("span.price ins .amount")
                original_price_el = card.select_one("span.price del .amount")
                badge_el = card.select_one(".badge.onsale")
                rating_el = card.select_one(".star-rating .body-font")
                stock_el = card.select_one(".product-inventory-notice--text")
                swatch_els = card.select(".product-card-swatch .visually-hidden")

                href = (
                    compare_el.get("data-product-url")
                    if compare_el and compare_el.get("data-product-url")
                    else title_el.get("href", "")
                )
                product_url = (
                    href if href.startswith("http") else f"https://www.simplytek.lk{href}"
                )

                products.append(
                    {
                        "source": "simplytek",
                        "scraped_date": ds,
                        "scraped_at_utc": datetime.utcnow().isoformat(),
                        "page": page,
                        "product_id": compare_el.get("data-product-id") if compare_el else None,
                        "product_handle": compare_el.get("data-product-handle") if compare_el else None,
                        "title_raw": title_el.get_text(" ", strip=True),
                        "price_current_raw": (
                            current_price_el.get_text(" ", strip=True)
                            if current_price_el
                            else None
                        ),
                        "price_original_raw": (
                            original_price_el.get_text(" ", strip=True)
                            if original_price_el
                            else None
                        ),
                        "discount_badge_raw": (
                            badge_el.get_text(" ", strip=True) if badge_el else None
                        ),
                        "rating_raw": (
                            rating_el.get_text(" ", strip=True) if rating_el else None
                        ),
                        "stock_status_raw": (
                            stock_el.get_text(" ", strip=True) if stock_el else None
                        ),
                        "colors_raw": [
                            s.get_text(" ", strip=True)
                            for s in swatch_els
                            if s.get_text(strip=True)
                        ],
                        "product_url": product_url,
                    }
                )

            if page < 3:
                time.sleep(5)

        output_path = RAW_DIR / f"simplytek_raw_{ds}.json"
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(products, f, indent=2, ensure_ascii=False)

        print(f"Scraped {len(products)} raw product records -> {output_path}", flush=True)
        return str(output_path)

    @task()
    def validate_raw_output(file_path: str) -> str:
        path = Path(file_path)
        if not path.exists():
            raise FileNotFoundError(f"Expected output file missing: {file_path}")

        with open(path, "r", encoding="utf-8") as f:
            records = json.load(f)

        if not records:
            raise ValueError("0 products extracted.")

        empty_titles = [r for r in records if not (r.get("title_raw") or "").strip()]
        empty_prices = [r for r in records if not (r.get("price_current_raw") or "").strip()]
        unique_ids = {r.get("product_id") for r in records if r.get("product_id")}

        if empty_titles or empty_prices:
            raise ValueError(
                f"Data quality check failed: {len(empty_titles)} empty titles, "
                f"{len(empty_prices)} empty prices."
            )

        print(
            f"Validation passed: {len(records)} records "
            f"({len(unique_ids)} unique product IDs)."
        )
        return file_path

    @task()
    def upload_to_s3(file_path: str, ds: str = None) -> str:
        bucket = os.environ["S3_BUCKET_NAME"]
        endpoint_url = os.environ.get("S3_ENDPOINT_URL") or None
        file_name = Path(file_path).name
        s3_key = f"bronze/simplytek/scraped_date={ds}/{file_name}"

        s3 = boto3.client("s3", endpoint_url=endpoint_url)
        s3.upload_file(file_path, bucket, s3_key)

        s3_uri = f"s3://{bucket}/{s3_key}"
        print(f"Uploaded Bronze snapshot -> {s3_uri}")
        return s3_uri

    @task()
    def bronze_to_silver(bronze_uri: str, ds: str = None) -> str:
        print(f"Triggering Silver transformation for {bronze_uri}")
        run_spark_job("/opt/spark/jobs/bronze_to_silver.py", ds)
        return ds

    @task()
    def silver_to_gold(run_date: str) -> str:
        print(f"Triggering Gold aggregations for {run_date}")
        run_spark_job("/opt/spark/jobs/silver_to_gold.py", run_date)
        return run_date

    raw_file = scrape_catalog()
    validated_file = validate_raw_output(raw_file)
    bronze_uri = upload_to_s3(validated_file)
    silver_date = bronze_to_silver(bronze_uri)
    silver_to_gold(silver_date)


simplytek_extract_pipeline()