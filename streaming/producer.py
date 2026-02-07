"""
Kafka producer — simulates real-time telecom transactions.

Events: payment, churn, signup, support_ticket
Publishes to the 'telecom-events' topic every 0.5-3 seconds.
"""

import json
import time
import random
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

KAFKA_BROKER = "kafka:9092"
TOPIC = "telecom-events"

# Realistic customer ID pool (mimics Telco format)
CUSTOMER_IDS = [
    f"{random.randint(1000,9999)}-{''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=5))}"
    for _ in range(300)
]

EVENT_WEIGHTS = {
    "payment": 45,
    "support_ticket": 25,
    "signup": 15,
    "churn": 15,
}

CONTRACTS = ["Month-to-month", "One year", "Two year"]

PAYMENT_METHODS = [
    "Electronic check",
    "Mailed check",
    "Bank transfer (automatic)",
    "Credit card (automatic)",
]

TICKET_TEXTS = [
    "Internet has been very slow for the past week.",
    "Billing error on my last statement, need correction.",
    "Want to upgrade my current plan.",
    "Cancelling service due to relocating.",
    "Experiencing service outage in my area since yesterday.",
    "Monthly charges seem too high, considering other providers.",
    "Technical issue with TV streaming, buffering constantly.",
    "Need help setting up the new router I received.",
    "Overcharged on last bill, requesting a refund.",
    "Unable to login to my account, need password reset.",
    "Frequent call drops on my mobile line.",
    "Would like to add a second phone line to my account.",
]

CHURN_REASONS = ["Price", "Competitor", "Moving", "Service quality", "No longer needed"]

GENDERS = ["Male", "Female"]

INTERNET_SERVICES = ["DSL", "Fiber optic", "No"]


def create_event():
    types = list(EVENT_WEIGHTS.keys())
    weights = list(EVENT_WEIGHTS.values())
    event_type = random.choices(types, weights=weights, k=1)[0]

    event = {
        "event_id": str(uuid.uuid4())[:12],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "event_type": event_type,
        "customerID": random.choice(CUSTOMER_IDS),
    }

    if event_type == "payment":
        event["amount"] = round(random.uniform(18.0, 120.0), 2)
        event["method"] = random.choice(PAYMENT_METHODS)
    elif event_type == "signup":
        event["contract"] = random.choice(CONTRACTS)
        event["monthly_charges"] = round(random.uniform(18.0, 110.0), 2)
        event["gender"] = random.choice(GENDERS)
        event["internet_service"] = random.choice(INTERNET_SERVICES)
    elif event_type == "churn":
        event["reason"] = random.choice(CHURN_REASONS)
        event["contract"] = random.choice(CONTRACTS)
    elif event_type == "support_ticket":
        event["ticket_text"] = random.choice(TICKET_TEXTS)

    return event


def main():
    print("[producer] Connecting to Kafka...", flush=True)

    producer = None
    for attempt in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            print(f"[producer] Connected on attempt {attempt + 1}", flush=True)
            break
        except Exception:
            time.sleep(2)

    if producer is None:
        print("[producer] FATAL: Could not connect to Kafka after 30 attempts", flush=True)
        raise SystemExit(1)

    print(f"[producer] Streaming events to '{TOPIC}'", flush=True)
    count = 0

    while True:
        event = create_event()
        producer.send(TOPIC, value=event)
        count += 1
        if count % 25 == 0:
            producer.flush()
            print(f"[producer] {count} events sent", flush=True)

        time.sleep(random.uniform(0.5, 2.5))


if __name__ == "__main__":
    main()
