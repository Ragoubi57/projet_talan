# Telecom Churn Data Pipeline

End-to-end data platform combining **batch ELT** (Airflow, DuckDB, MinIO) with **real-time streaming** (Kafka) and a **live Streamlit dashboard**. Built for demonstrating a modern data value chain on telecom churn data.

---

## Architecture

```
                         +-----------+
  CSV / JSON  ---------> |   MinIO   | <--------- Kafka Consumer
  (raw files)            | (S3 lake) |            (live_events.json)
                         +-----+-----+
                               |
              +----------------+----------------+
              |                                 |
       +------v------+                  +-------v-------+
       |   Airflow   |                  |    Kafka      |
       |  10-task DAG|                  | Producer/     |
       | (DuckDB SQL)|                  | Consumer      |
       +------+------+                  +-------+-------+
              |                                 |
              v                                 v
       processed/                        streaming/
       churn_analytics.parquet           live_events.json
              |                                 |
              +----------------+----------------+
                               |
                        +------v------+
                        |  Streamlit  |
                        |  Dashboard  |
                        +-------------+
                        Batch + Live tabs
```

## Services

| Service | Image | Port | Role |
|---------|-------|------|------|
| **MinIO** | `minio/minio:latest` | 9000 (API), 9001 (Console) | S3-compatible data lake |
| **Zookeeper** | `confluentinc/cp-zookeeper:7.5.0` | 2181 | Kafka coordination |
| **Kafka** | `confluentinc/cp-kafka:7.5.0` | 9092 | Event streaming broker |
| **Kafka Producer** | `python:3.11-slim` | — | Simulates OLTP transactions |
| **Kafka Consumer** | `python:3.11-slim` | — | Writes rolling events to MinIO |
| **Airflow** | `apache/airflow:2.10.0` | 8080 | Batch ELT orchestration |
| **Streamlit** | `python:3.11-slim` | 8501 | Analytics dashboard |

## Prerequisites

- Docker and Docker Compose
- At least 4 GB of RAM available for containers
- Ports 8080, 8501, 9000, 9001 free

## Quick Start

```bash
# Build and start all services
docker compose up -d --build

# Wait ~60 seconds for Airflow to initialize

# Open Airflow UI and trigger the DAG
#   http://localhost:8080  (user: admin, password: admin)
#   Unpause "churn_pipeline", then click Trigger DAG

# Open the dashboard
#   http://localhost:8501
```

**Trigger via CLI:**

```bash
docker exec airflow_standalone airflow dags unpause churn_pipeline
docker exec airflow_standalone airflow dags trigger churn_pipeline
```

## Airflow DAG: `churn_pipeline`

The DAG has 10 tasks across 4 stages with parallel branches:

```
ensure_bucket
      |
      +---> ingest_billing -----> validate_billing -----> clean_billing -----+
      |                                                                      |
      +---> ingest_tickets -----> validate_tickets -----> clean_tickets -----+
                                                                             |
                                                                      join_datasets
                                                                             |
                                                                      export_parquet
                                                                             |
                                                                      quality_gate
```

| Task | Description |
|------|-------------|
| `ensure_bucket` | Creates the `telecom-data` MinIO bucket if it does not exist |
| `ingest_billing` | Uploads `churn_data.csv` (7,043 rows) to `raw/billing/` |
| `ingest_tickets` | Uploads `tickets.json` (3,719 tickets) to `raw/tickets/` |
| `validate_billing` | Checks row count > 0, required columns present |
| `validate_tickets` | Validates JSON array structure and required fields |
| `clean_billing` | Fixes `TotalCharges` blanks, casts numeric types, writes staging parquet |
| `clean_tickets` | Deduplicates tickets by customerID, writes staging parquet |
| `join_datasets` | LEFT JOIN billing + tickets on `customerID` via DuckDB |
| `export_parquet` | Writes final `processed/churn_analytics.parquet` to MinIO |
| `quality_gate` | Asserts null rate < 5%, row count matches, computes churn rate |

## Real-Time Streaming (Kafka)

The streaming layer simulates OLTP telecom transactions:

**Producer** generates events every 0.5–2.5 seconds:
- `payment` (45%) — customer payments with amount and method
- `support_ticket` (25%) — customer support requests
- `signup` (15%) — new customer registrations
- `churn` (15%) — customer cancellations with reason

**Consumer** reads from the `telecom-events` Kafka topic and writes a rolling window of the last 1,000 events to `s3://telecom-data/streaming/live_events.json` every 5 seconds.

## Dashboard

The Streamlit dashboard has two tabs:

### Batch Analytics
- KPI cards: total customers, churn rate, average charges
- Churn by contract type (grouped bar chart)
- Monthly charges distribution (overlaid histogram)
- Churn split donut chart
- Tenure box plot by churn status
- Multimodal table joining billing records with support ticket text

### Live Stream (auto-refreshes every 5 seconds)
- Real-time KPI counters: total events, events/min, payments, signups, churns
- Event type distribution bar chart
- Event throughput area chart (10-second windows)
- Scrolling transaction feed showing the 20 most recent events

## Data Flow

```
Raw sources               MinIO (S3)                    Consumers
-----------               ----------                    ---------
churn_data.csv   --DAG-->  raw/billing/
tickets.json     --DAG-->  raw/tickets/
                           staging/billing.parquet       (intermediate)
                           staging/tickets.parquet       (intermediate)
                           processed/churn_analytics.parquet --> Dashboard Tab 1

Kafka events     --Consumer-->  streaming/live_events.json  --> Dashboard Tab 2
```

## File Structure

```
.
├── docker-compose.yaml        # All 7 services
├── Dockerfile                 # Airflow image (DuckDB, s3fs, pandas)
├── README.md
├── dags/
│   ├── churn_pipeline.py      # 10-task Airflow DAG
│   └── data/raw/
│       ├── churn_data.csv     # Telecom billing data (7,043 rows)
│       └── tickets.json       # Support tickets (3,719 records)
├── dashboard/
│   ├── app.py                 # Streamlit dashboard (batch + live tabs)
│   └── Dockerfile
├── streaming/
│   ├── producer.py            # Kafka event producer
│   ├── consumer.py            # Kafka-to-MinIO consumer
│   └── Dockerfile
├── minio_data/                # MinIO persistent storage (auto-created)
├── logs/                      # Airflow logs (auto-created)
└── plugins/                   # Airflow plugins (empty)
```

## Access Points

| Service | URL | Credentials |
|---------|-----|-------------|
| Streamlit Dashboard | http://localhost:8501 | — |
| Airflow UI | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | admin / password123 |

## Troubleshooting

**DAG not visible in Airflow:** Wait 60 seconds after startup for the scheduler to parse DAGs.

**Dashboard shows "Could not load data":** The Airflow DAG must complete successfully first. Check the DAG run status in the Airflow UI.

**No streaming data on Live tab:** The Kafka producer and consumer need 15–30 seconds after startup to begin. Check logs with `docker logs kafka_producer` and `docker logs kafka_consumer`.

**MinIO connection errors:** Ensure the hostname is `minio-datalake` (hyphen, not underscore) in all configuration files.
