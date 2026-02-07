"""
Kafka consumer — reads telecom events and writes rolling batches to MinIO.

Maintains a deque of the last 1000 events and flushes to
s3://telecom-data/streaming/live_events.json every 5 seconds.
"""

import json
import time
from collections import deque

from kafka import KafkaConsumer
import s3fs

KAFKA_BROKER = "kafka:9092"
TOPIC = "telecom-events"
MINIO_ENDPOINT = "http://minio-datalake:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
BUCKET = "telecom-data"
OUTPUT_PATH = f"{BUCKET}/streaming/live_events.json"
FLUSH_INTERVAL = 5  # seconds
MAX_EVENTS = 1000


def get_s3():
    return s3fs.S3FileSystem(
        key=MINIO_ACCESS_KEY,
        secret=MINIO_SECRET_KEY,
        client_kwargs={
            "endpoint_url": MINIO_ENDPOINT,
            "region_name": "us-east-1",
        },
    )


def flush_to_minio(fs, events):
    payload = json.dumps(list(events), default=str)
    with fs.open(OUTPUT_PATH, "w") as f:
        f.write(payload)


def main():
    # --- Connect to Kafka with retries ---
    print("[consumer] Connecting to Kafka...", flush=True)
    consumer = None
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                group_id="minio-writer",
            )
            print(f"[consumer] Kafka connected on attempt {attempt + 1}", flush=True)
            break
        except Exception:
            time.sleep(2)

    if consumer is None:
        print("[consumer] FATAL: Could not connect to Kafka", flush=True)
        raise SystemExit(1)

    # --- Connect to MinIO with retries ---
    fs = None
    for attempt in range(15):
        try:
            fs = get_s3()
            if not fs.exists(BUCKET):
                fs.mkdir(BUCKET)
            print(f"[consumer] MinIO connected on attempt {attempt + 1}", flush=True)
            break
        except Exception:
            time.sleep(2)

    if fs is None:
        print("[consumer] FATAL: Could not connect to MinIO", flush=True)
        raise SystemExit(1)

    events = deque(maxlen=MAX_EVENTS)
    last_flush = time.time()

    print(f"[consumer] Polling '{TOPIC}', flushing to MinIO every {FLUSH_INTERVAL}s", flush=True)

    while True:
        records = consumer.poll(timeout_ms=2000)
        for _, messages in records.items():
            for msg in messages:
                events.append(msg.value)

        now = time.time()
        if now - last_flush >= FLUSH_INTERVAL and len(events) > 0:
            try:
                flush_to_minio(fs, events)
                last_flush = now
                print(f"[consumer] Flushed {len(events)} events to MinIO", flush=True)
            except Exception as e:
                print(f"[consumer] Flush error: {e}", flush=True)
                try:
                    fs = get_s3()
                except Exception:
                    pass


if __name__ == "__main__":
    main()
