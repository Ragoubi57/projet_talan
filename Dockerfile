# Use the official Airflow image
FROM apache/airflow:2.10.0

# Install the necessary libraries for the ELT pipeline
RUN pip install --no-cache-dir \
    apache-airflow-providers-amazon \
    duckdb \
    s3fs \
    pandas