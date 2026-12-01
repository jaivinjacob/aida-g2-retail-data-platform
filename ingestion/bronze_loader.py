import os
import sys
import json
import time
import logging
import requests
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv, find_dotenv
from databricks import sql

# Resolve project root so imports and paths work from root or ingestion/
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.simulator import OlistAPISimulator

# Load environment variables
env_path = find_dotenv(usecwd=True) or str(PROJECT_ROOT / ".env")
load_dotenv(env_path, override=True)

# Configure Logging (Console + File)
log_dir = PROJECT_ROOT / "logs"
log_dir.mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(log_dir / "ingestion.log"),
        logging.StreamHandler(sys.stdout),
    ],
    force=True,
)
logger = logging.getLogger("bronze_loader")

CATALOG = "olist_dev"
SCHEMA = "bronze"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw_landing"

BASELINE_START = "2016-09-04"
BASELINE_END = "2017-12-31"


def get_databricks_config() -> tuple[str, str, str]:
    required_vars = ["DATABRICKS_HOST", "DATABRICKS_HTTP_PATH", "DATABRICKS_TOKEN"]
    missing = [v for v in required_vars if not os.getenv(v)]
    if missing:
        raise EnvironmentError(f"Missing required environment variables: {missing}")

    host = os.environ["DATABRICKS_HOST"].strip().rstrip("/")
    http_path = os.environ["DATABRICKS_HTTP_PATH"].strip()
    token = os.environ["DATABRICKS_TOKEN"].strip()
    return host, http_path, token


def get_sql_connection(host: str, http_path: str, token: str):
    return sql.connect(
        server_hostname=host.replace("https://", ""),
        http_path=http_path,
        access_token=token,
        _socket_timeout=120,
        retry_stop_after_attempts_count=2,
    )


def upload_ndjson_direct(records: list[dict], file_name: str, host: str, token: str) -> str:
    """Uploads records as NDJSON (1 JSON object per line) via Databricks Files REST API."""
    target_volume_file = f"{VOLUME_PATH}/{file_name}"
    url = f"{host}/api/2.0/fs/files{target_volume_file}"
    headers = {"Authorization": f"Bearer {token}"}

    ndjson_bytes = "\n".join(json.dumps(rec, default=str) for rec in records).encode("utf-8")
    resp = requests.put(url, headers=headers, data=ndjson_bytes, params={"overwrite": "true"}, timeout=120)
    resp.raise_for_status()

    logger.info(f"Uploaded {len(records)} NDJSON records -> {target_volume_file}")
    return target_volume_file


def initialize_bronze_tables(cursor):
    """Creates the watermark control table and all Bronze Delta tables if they don't exist."""
    cursor.execute(f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.ingestion_watermark (
            pipeline_name STRING,
            last_processed_date DATE,
            records_loaded INT,
            updated_at TIMESTAMP
        ) USING DELTA
    """)

    cursor.execute(f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.orders_raw_json (
            order_id STRING,
            batch_date DATE,
            ingested_at TIMESTAMP,
            raw_payload STRING
        ) USING DELTA
    """)

    for table_name in ("products_raw", "sellers_raw", "geolocation_raw"):
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.{table_name} (
                ingested_at TIMESTAMP,
                raw_payload STRING
            ) USING DELTA
        """)


def load_static_catalog_reference(cursor, simulator: OlistAPISimulator, host: str, token: str):
    """Loads static reference tables (products, sellers, geolocation) if not already loaded."""
    cursor.execute(f"""
        SELECT COUNT(*)
        FROM {CATALOG}.{SCHEMA}.ingestion_watermark
        WHERE pipeline_name = 'olist_catalog_reference'
    """)
    if cursor.fetchone()[0] > 0:
        logger.info("Static catalog reference tables already loaded. Skipping.")
        return

    logger.info("Loading static catalog reference tables (products, sellers, geolocation)...")
    catalog_data = simulator.get_catalog_reference()
    total_ref_records = 0

    for entity_name, records in catalog_data.items():
        if not records:
            continue

        table_name = f"{entity_name}_raw"
        volume_file = upload_ndjson_direct(records, f"{entity_name}_reference.jsonl", host, token)

        cursor.execute(f"TRUNCATE TABLE {CATALOG}.{SCHEMA}.{table_name}")
        cursor.execute(f"""
            INSERT INTO {CATALOG}.{SCHEMA}.{table_name}
            SELECT
                CURRENT_TIMESTAMP() AS ingested_at,
                to_json(struct(*)) AS raw_payload
            FROM read_files('{volume_file}', format => 'json')
        """)
        total_ref_records += len(records)
        logger.info(f"Loaded {len(records)} rows into {CATALOG}.{SCHEMA}.{table_name}")

    cursor.execute(f"""
        INSERT INTO {CATALOG}.{SCHEMA}.ingestion_watermark
        VALUES ('olist_catalog_reference', CURRENT_DATE(), {total_ref_records}, CURRENT_TIMESTAMP())
    """)
    logger.info("Static catalog reference load complete.")


def load_baseline_orders(cursor, simulator: OlistAPISimulator, host: str, token: str):
    """Loads the historical baseline orders (2016-09-04 to 2017-12-31) if not already loaded."""
    cursor.execute(f"""
        SELECT MAX(last_processed_date)
        FROM {CATALOG}.{SCHEMA}.ingestion_watermark
        WHERE pipeline_name = 'olist_orders_api'
    """)
    row = cursor.fetchone()
    last_date = row[0] if row and row[0] else None

    if last_date is not None and str(last_date) >= BASELINE_END:
        logger.info(f"Baseline orders already loaded up to {last_date}. Skipping.")
        return

    start_dt = datetime.strptime(BASELINE_START, "%Y-%m-%d").date()
    end_dt = datetime.strptime(BASELINE_END, "%Y-%m-%d").date()
    window_days = (end_dt - start_dt).days + 1

    logger.info(f"Extracting baseline orders from {BASELINE_START} to {BASELINE_END} ({window_days} days)...")
    records = simulator.get_orders_batch(target_date=BASELINE_START, window_days=window_days)

    if not records:
        logger.warning(f"No orders found between {BASELINE_START} and {BASELINE_END}.")
        return

    file_name = f"orders_batch_{BASELINE_START}_to_{BASELINE_END}.jsonl"
    volume_file = upload_ndjson_direct(records, file_name, host, token)

    logger.info(f"Merging {len(records)} orders into {CATALOG}.{SCHEMA}.orders_raw_json...")
    cursor.execute(f"""
        MERGE INTO {CATALOG}.{SCHEMA}.orders_raw_json AS target
        USING (
            SELECT
                order_id,
                CAST('{BASELINE_END}' AS DATE) AS batch_date,
                CURRENT_TIMESTAMP() AS ingested_at,
                to_json(struct(*)) AS raw_payload
            FROM read_files('{volume_file}', format => 'json')
        ) AS source
        ON target.order_id = source.order_id
        WHEN NOT MATCHED THEN INSERT *
    """)

    cursor.execute(f"""
        INSERT INTO {CATALOG}.{SCHEMA}.ingestion_watermark
        VALUES ('olist_orders_api', CAST('{BASELINE_END}' AS DATE), {len(records)}, CURRENT_TIMESTAMP())
    """)
    logger.info(f"Baseline load complete: {len(records)} orders loaded (watermark -> {BASELINE_END}).")


def run_pipeline():
    t0 = time.time()
    host, http_path, token = get_databricks_config()

    logger.info("Initializing OlistAPISimulator...")
    simulator = OlistAPISimulator(data_dir=PROJECT_ROOT / "olist_dataset")

    try:
        with get_sql_connection(host, http_path, token) as conn:
            with conn.cursor() as cursor:
                initialize_bronze_tables(cursor)
                load_static_catalog_reference(cursor, simulator, host, token)
                load_baseline_orders(cursor, simulator, host, token)

        logger.info(f"Bronze baseline ingestion finished in {time.time() - t0:.1f}s.")

    except Exception as e:
        logger.error(f"Bronze ingestion failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    run_pipeline()