FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir kafka-python-ng s3fs

COPY producer.py consumer.py /app/
