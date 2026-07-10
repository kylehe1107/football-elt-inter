"""
Load the PySpark-cleaned Parquet files (data/processed/) into BigQuery
raw tables. This is the "L" in ELT — data lands as-is (already typed and
deduped by spark_clean.py) and all business transformation happens next,
in dbt, where it's version-controlled and testable.
"""
import glob
import os

from dotenv import load_dotenv
from google.cloud import bigquery
from google.oauth2 import service_account

load_dotenv()

PROCESSED_DIR = "data/processed"
TABLES = ["results", "goalscorers", "shootouts"]


def get_client():
    keyfile = os.environ["GOOGLE_APPLICATION_CREDENTIALS"]
    project = os.environ["GCP_PROJECT_ID"]
    creds = service_account.Credentials.from_service_account_file(keyfile)
    return bigquery.Client(credentials=creds, project=project)


def load_table(client, dataset, table_name):
    parquet_files = glob.glob(f"{PROCESSED_DIR}/{table_name}/*.parquet")
    if not parquet_files:
        raise FileNotFoundError(
            f"No Parquet files found for {table_name} — run ingestion/spark_clean.py first"
        )

    table_id = f"{client.project}.{dataset}.raw_{table_name}"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    with open(parquet_files[0], "rb") as f:
        job = client.load_table_from_file(f, table_id, job_config=job_config)
    job.result()  # block until load finishes, raises on error

    table = client.get_table(table_id)
    print(f"Loaded {table.num_rows:>7} rows -> {table_id}")


def main():
    client = get_client()
    dataset = os.environ["BQ_RAW_DATASET"]

    for table_name in TABLES:
        load_table(client, dataset, table_name)


if __name__ == "__main__":
    main()
