import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("ORDERS_TOPIC", "orders.raw")
SLEEP_SECONDS = float(os.getenv("ORDERS_INTERVAL", "0.5"))


def _timestamp() -> str:
    return datetime.now(tz=timezone.utc).isoformat().replace("+00:00", "Z")


def generate_order() -> dict:
    anomaly = random.random() < 0.05
    basket = abs(random.gauss(80.0, 25.0))
    if anomaly:
        basket *= random.uniform(4.0, 7.0)
    return {
        "event_id": str(uuid.uuid4()),
        "ts": _timestamp(),
        "user_id": f"u_{random.randint(1, 5000)}",
        "basket_value": round(basket, 2),
        "items": [
            {
                "sku": f"SKU-{random.randint(100, 999)}",
                "qty": random.randint(1, 3),
                "price": round(max(basket / random.randint(1, 3), 1.0), 2),
            }
        ],
        "country": random.choice(["FI", "SE", "DE", "EE", "NO"]),
        "payment_method": random.choice(["card", "paypal", "klarna"]),
        "ip": f"203.0.113.{random.randint(1, 254)}",
        "device_hash": f"dh_{random.randint(1, 500)}",
        "attempts_last_24h": random.choice([0, 1, 2, 3, 5]) if anomaly else random.choice([0, 1, 2]),
    }


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    once = os.getenv("ORDERS_RUN_ONCE", "false").lower() == "true"
    try:
        while True:
            payload = generate_order()
            producer.send(TOPIC, payload)
            producer.flush()
            if once:
                break
            time.sleep(SLEEP_SECONDS)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
