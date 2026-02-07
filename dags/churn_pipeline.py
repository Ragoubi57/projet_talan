"""
Telecom Churn ELT Pipeline
---------------------------
10-task Airflow DAG with parallel branches for ingestion, validation,
cleaning, joining, export, and quality checks.

Task graph:

    ensure_bucket
         |
    +----+----+
    |         |
  ingest    ingest
  billing   tickets
    |         |
  validate  validate
  billing   tickets
    |         |
  clean     clean
  billing   tickets
    |         |
    +----+----+
         |
    join_datasets
         |
    export_parquet
         |
    quality_gate
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os

MINIO_ENDPOINT = "http://minio-datalake:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
MINIO_BUCKET = "telecom-data"
RAW_DATA_DIR = os.path.join(os.path.dirname(__file__), "data", "raw")

default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _get_s3fs():
    import s3fs
    return s3fs.S3FileSystem(
        key=MINIO_ACCESS_KEY,
        secret=MINIO_SECRET_KEY,
        client_kwargs={"endpoint_url": MINIO_ENDPOINT, "region_name": "us-east-1"},
    )


def _get_duckdb():
    import duckdb
    con = duckdb.connect(database=":memory:")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_region='us-east-1';")
    con.execute(f"SET s3_access_key_id='{MINIO_ACCESS_KEY}';")
    con.execute(f"SET s3_secret_access_key='{MINIO_SECRET_KEY}';")
    con.execute(f"SET s3_endpoint='minio-datalake:9000';")
    con.execute(f"SET s3_use_ssl=false;")
    con.execute(f"SET s3_url_style='path';")
    return con


# ---------------------------------------------------------------------------
# Task 1: Ensure MinIO bucket exists
# ---------------------------------------------------------------------------
def ensure_bucket(**kwargs):
    fs = _get_s3fs()
    if not fs.exists(MINIO_BUCKET):
        fs.mkdir(MINIO_BUCKET)
        print(f"Created bucket '{MINIO_BUCKET}'")
    else:
        print(f"Bucket '{MINIO_BUCKET}' already exists")


# ---------------------------------------------------------------------------
# Task 2a: Ingest billing CSV to MinIO
# ---------------------------------------------------------------------------
def ingest_billing(**kwargs):
    fs = _get_s3fs()
    src = os.path.join(RAW_DATA_DIR, "churn_data.csv")
    dst = f"{MINIO_BUCKET}/raw/billing/churn_data.csv"
    with open(src, "rb") as f_in, fs.open(dst, "wb") as f_out:
        f_out.write(f_in.read())
    size_mb = os.path.getsize(src) / 1_048_576
    print(f"Uploaded churn_data.csv ({size_mb:.1f} MB) -> s3://{dst}")


# ---------------------------------------------------------------------------
# Task 2b: Ingest tickets JSON to MinIO
# ---------------------------------------------------------------------------
def ingest_tickets(**kwargs):
    fs = _get_s3fs()
    src = os.path.join(RAW_DATA_DIR, "tickets.json")
    dst = f"{MINIO_BUCKET}/raw/tickets/tickets.json"
    with open(src, "rb") as f_in, fs.open(dst, "wb") as f_out:
        f_out.write(f_in.read())
    size_kb = os.path.getsize(src) / 1024
    print(f"Uploaded tickets.json ({size_kb:.0f} KB) -> s3://{dst}")


# ---------------------------------------------------------------------------
# Task 3a: Validate billing data
# ---------------------------------------------------------------------------
def validate_billing(**kwargs):
    con = _get_duckdb()
    row_count = con.execute("""
        SELECT COUNT(*) FROM read_csv_auto(
            's3://telecom-data/raw/billing/churn_data.csv',
            header=true, all_varchar=true
        )
    """).fetchone()[0]
    print(f"Billing CSV row count: {row_count}")
    assert row_count > 0, "Billing CSV is empty"

    cols = con.execute("""
        SELECT column_name FROM (
            DESCRIBE SELECT * FROM read_csv_auto(
                's3://telecom-data/raw/billing/churn_data.csv',
                header=true, all_varchar=true
            )
        )
    """).fetchdf()["column_name"].tolist()

    required = ["customerID", "Churn", "TotalCharges", "MonthlyCharges", "Contract"]
    missing = [c for c in required if c not in cols]
    assert not missing, f"Missing required columns: {missing}"
    print(f"Billing schema validated: {len(cols)} columns, required columns present")
    con.close()


# ---------------------------------------------------------------------------
# Task 3b: Validate ticket data
# ---------------------------------------------------------------------------
def validate_tickets(**kwargs):
    con = _get_duckdb()
    row_count = con.execute("""
        SELECT COUNT(*) FROM read_json_auto(
            's3://telecom-data/raw/tickets/tickets.json', format='array'
        )
    """).fetchone()[0]
    print(f"Tickets JSON row count: {row_count}")
    assert row_count > 0, "Tickets JSON is empty"

    cols = con.execute("""
        SELECT column_name FROM (
            DESCRIBE SELECT * FROM read_json_auto(
                's3://telecom-data/raw/tickets/tickets.json', format='array'
            )
        )
    """).fetchdf()["column_name"].tolist()

    assert "customerID" in cols, "tickets.json missing 'customerID'"
    assert "ticket_text" in cols, "tickets.json missing 'ticket_text'"
    print(f"Tickets schema validated: {len(cols)} columns")
    con.close()


# ---------------------------------------------------------------------------
# Task 4a: Clean billing data -> staging parquet
# ---------------------------------------------------------------------------
def clean_billing(**kwargs):
    con = _get_duckdb()
    con.execute("""
        COPY (
            SELECT
                customerID,
                gender,
                SeniorCitizen,
                Partner,
                Dependents,
                TRY_CAST(tenure AS INTEGER) AS tenure,
                PhoneService,
                MultipleLines,
                InternetService,
                OnlineSecurity,
                OnlineBackup,
                DeviceProtection,
                TechSupport,
                StreamingTV,
                StreamingMovies,
                Contract,
                PaperlessBilling,
                PaymentMethod,
                TRY_CAST(MonthlyCharges AS DOUBLE) AS MonthlyCharges,
                CASE
                    WHEN TRIM(TotalCharges) = '' THEN 0.0
                    ELSE TRY_CAST(TotalCharges AS DOUBLE)
                END AS TotalCharges,
                CASE
                    WHEN LOWER(Churn) = 'yes' THEN 1
                    WHEN LOWER(Churn) = 'no'  THEN 0
                    ELSE NULL
                END AS Churn
            FROM read_csv_auto(
                's3://telecom-data/raw/billing/churn_data.csv',
                header=true, all_varchar=true
            )
        ) TO 's3://telecom-data/staging/billing_clean.parquet'
        (FORMAT PARQUET, OVERWRITE_OR_IGNORE true);
    """)
    count = con.execute("""
        SELECT COUNT(*) FROM read_parquet('s3://telecom-data/staging/billing_clean.parquet')
    """).fetchone()[0]
    print(f"Cleaned billing data: {count} rows -> staging/billing_clean.parquet")
    con.close()


# ---------------------------------------------------------------------------
# Task 4b: Clean ticket data -> staging parquet (deduplicate)
# ---------------------------------------------------------------------------
def clean_tickets(**kwargs):
    con = _get_duckdb()
    con.execute("""
        COPY (
            SELECT DISTINCT customerID, ticket_text
            FROM read_json_auto(
                's3://telecom-data/raw/tickets/tickets.json', format='array'
            )
            WHERE customerID IS NOT NULL AND ticket_text IS NOT NULL
        ) TO 's3://telecom-data/staging/tickets_clean.parquet'
        (FORMAT PARQUET, OVERWRITE_OR_IGNORE true);
    """)
    count = con.execute("""
        SELECT COUNT(*) FROM read_parquet('s3://telecom-data/staging/tickets_clean.parquet')
    """).fetchone()[0]
    print(f"Cleaned and deduplicated tickets: {count} rows -> staging/tickets_clean.parquet")
    con.close()


# ---------------------------------------------------------------------------
# Task 5: LEFT JOIN billing + tickets
# ---------------------------------------------------------------------------
def join_datasets(**kwargs):
    con = _get_duckdb()
    con.execute("""
        COPY (
            SELECT
                b.*,
                t.ticket_text
            FROM read_parquet('s3://telecom-data/staging/billing_clean.parquet') b
            LEFT JOIN read_parquet('s3://telecom-data/staging/tickets_clean.parquet') t
                ON b.customerID = t.customerID
        ) TO 's3://telecom-data/staging/joined.parquet'
        (FORMAT PARQUET, OVERWRITE_OR_IGNORE true);
    """)
    total = con.execute("SELECT COUNT(*) FROM read_parquet('s3://telecom-data/staging/joined.parquet')").fetchone()[0]
    with_ticket = con.execute("""
        SELECT COUNT(*) FROM read_parquet('s3://telecom-data/staging/joined.parquet')
        WHERE ticket_text IS NOT NULL
    """).fetchone()[0]
    print(f"Joined dataset: {total} rows, {with_ticket} with ticket text")
    con.close()


# ---------------------------------------------------------------------------
# Task 6: Export final analytics parquet
# ---------------------------------------------------------------------------
def export_parquet(**kwargs):
    con = _get_duckdb()
    con.execute("""
        COPY (
            SELECT * FROM read_parquet('s3://telecom-data/staging/joined.parquet')
        ) TO 's3://telecom-data/processed/churn_analytics.parquet'
        (FORMAT PARQUET, OVERWRITE_OR_IGNORE true);
    """)
    count = con.execute("""
        SELECT COUNT(*) FROM read_parquet('s3://telecom-data/processed/churn_analytics.parquet')
    """).fetchone()[0]
    print(f"Exported analytics parquet: {count} rows -> processed/churn_analytics.parquet")
    con.close()


# ---------------------------------------------------------------------------
# Task 7: Data quality gate
# ---------------------------------------------------------------------------
def quality_gate(**kwargs):
    con = _get_duckdb()

    total = con.execute("SELECT COUNT(*) FROM read_parquet('s3://telecom-data/processed/churn_analytics.parquet')").fetchone()[0]
    assert total > 0, "Quality gate FAILED: analytics parquet is empty"

    nulls = con.execute("""
        SELECT
            COUNT(*) FILTER (WHERE customerID IS NULL) AS null_id,
            COUNT(*) FILTER (WHERE Churn IS NULL) AS null_churn,
            COUNT(*) FILTER (WHERE MonthlyCharges IS NULL) AS null_monthly
        FROM read_parquet('s3://telecom-data/processed/churn_analytics.parquet')
    """).fetchdf()

    null_id = int(nulls["null_id"].iloc[0])
    null_churn = int(nulls["null_churn"].iloc[0])
    null_monthly = int(nulls["null_monthly"].iloc[0])

    assert null_id == 0, f"Quality gate FAILED: {null_id} null customerIDs"
    assert null_churn == 0, f"Quality gate FAILED: {null_churn} null Churn values"

    churn_rate = con.execute("""
        SELECT AVG(Churn) * 100 FROM read_parquet('s3://telecom-data/processed/churn_analytics.parquet')
    """).fetchone()[0]

    print(f"Quality gate PASSED:")
    print(f"  Total rows:        {total}")
    print(f"  Null customerIDs:  {null_id}")
    print(f"  Null Churn:        {null_churn}")
    print(f"  Null Monthly:      {null_monthly}")
    print(f"  Churn rate:        {churn_rate:.1f}%")
    con.close()


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="churn_pipeline",
    default_args=default_args,
    description="Telecom Churn ELT pipeline: Ingest, validate, clean, join, export, quality check",
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["telecom", "elt", "duckdb", "minio"],
) as dag:

    t_bucket    = PythonOperator(task_id="ensure_bucket",    python_callable=ensure_bucket)
    t_ing_bill  = PythonOperator(task_id="ingest_billing",   python_callable=ingest_billing)
    t_ing_tick  = PythonOperator(task_id="ingest_tickets",   python_callable=ingest_tickets)
    t_val_bill  = PythonOperator(task_id="validate_billing", python_callable=validate_billing)
    t_val_tick  = PythonOperator(task_id="validate_tickets", python_callable=validate_tickets)
    t_cln_bill  = PythonOperator(task_id="clean_billing",    python_callable=clean_billing)
    t_cln_tick  = PythonOperator(task_id="clean_tickets",    python_callable=clean_tickets)
    t_join      = PythonOperator(task_id="join_datasets",    python_callable=join_datasets)
    t_export    = PythonOperator(task_id="export_parquet",   python_callable=export_parquet)
    t_quality   = PythonOperator(task_id="quality_gate",     python_callable=quality_gate)

    # Parallel branches: billing and tickets processed independently
    t_bucket >> [t_ing_bill, t_ing_tick]
    t_ing_bill >> t_val_bill >> t_cln_bill
    t_ing_tick >> t_val_tick >> t_cln_tick
    [t_cln_bill, t_cln_tick] >> t_join >> t_export >> t_quality
