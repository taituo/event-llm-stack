import json
import os
from typing import Any, Dict

import requests
from kafka import KafkaConsumer


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
ALERT_TOPICS = os.getenv(
    "ALERT_TOPICS",
    "alerts.orders,alerts.logs,alerts.sensors",
).split(",")
GROUP_ID = os.getenv("HERALD_CONSUMER_GROUP", "cg.herald.alerts")
DISCORD_WEBHOOK = os.getenv("DISCORD_WEBHOOK_URL")


def format_embed(alert: Dict[str, Any]) -> Dict[str, Any]:
    next_steps = "\n".join(f"• {step}" for step in alert.get("next_steps", [])) or "N/A"
    severity = alert.get("severity", "unknown").upper()
    return {
        "embeds": [
            {
                "title": f"[{alert.get('domain', 'unknown').upper()}] {alert.get('title', 'Alert')}",
                "description": alert.get("summary", ""),
                "color": 16711680 if severity == "HIGH" else 16753920,
                "fields": [
                    {"name": "Severity", "value": severity, "inline": True},
                    {"name": "Next steps", "value": next_steps, "inline": False},
                ],
            }
        ]
    }


def send_alert(alert: Dict[str, Any]) -> None:
    if not DISCORD_WEBHOOK:
        print("DISCORD_WEBHOOK_URL not set; skipping notification")
        return
    payload = format_embed(alert)
    response = requests.post(DISCORD_WEBHOOK, json=payload, timeout=10)
    if response.status_code >= 400:
        print(f"Discord webhook failed: {response.status_code} {response.text}")


def main() -> None:
    consumer = KafkaConsumer(
        *ALERT_TOPICS,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
    )
    for message in consumer:
        alert = message.value
        if isinstance(alert, dict):
            send_alert(alert)


if __name__ == "__main__":
    main()
