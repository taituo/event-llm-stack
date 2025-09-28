import json
import os
from typing import Any, Dict

import requests
from kafka import KafkaConsumer, KafkaProducer
from langchain_aws import ChatBedrockConverse
from langchain.prompts import ChatPromptTemplate


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
INPUT_TOPIC = os.getenv("ORDERS_INPUT_TOPIC", "orders.raw")
ALERT_TOPIC = os.getenv("ORDERS_ALERT_TOPIC", "alerts.orders")
GROUP_ID = os.getenv("ORDERS_CONSUMER_GROUP", "cg.sentinel.orders")

BEDROCK_MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-haiku-20240307-v1:0")
LANGFLOW_URL = os.getenv("LANGFLOW_URL")
LANGFLOW_FLOW_ID = os.getenv("LANGFLOW_FLOW_ID")


PROMPT = ChatPromptTemplate.from_messages(
    [
        (
            "system",
            "You are a fraud analyst. Summarise why the given e-commerce order might be risky and suggest two next actions.",
        ),
        ("human", "Order JSON: {order_json}"),
    ]
)


def load_llm() -> ChatBedrockConverse:
    return ChatBedrockConverse(model=BEDROCK_MODEL_ID)


def is_anomalous(order: Dict[str, Any]) -> bool:
    high_value = order.get("basket_value", 0) >= 400
    many_attempts = order.get("attempts_last_24h", 0) >= 5
    mismatch = order.get("country") not in {"FI", "SE", "NO", "DK"}
    return high_value or many_attempts or mismatch


def run_langflow(order: Dict[str, Any]) -> str:
    if not (LANGFLOW_URL and LANGFLOW_FLOW_ID):
        raise ValueError("LangFlow configuration missing")
    payload = {"input_value": json.dumps(order)}
    url = f"{LANGFLOW_URL.rstrip('/')}/api/v1/run/{LANGFLOW_FLOW_ID}?stream=false"
    response = requests.post(url, json=payload, timeout=30)
    response.raise_for_status()
    data = response.json()
    return data.get("outputs", [{}])[0].get("outputs", [{}])[0].get("results", {}).get("message", "")


def build_summary(order: Dict[str, Any], llm: ChatBedrockConverse) -> str:
    if LANGFLOW_URL and LANGFLOW_FLOW_ID:
        try:
            return run_langflow(order)
        except Exception as exc:  # noqa: BLE001
            print(f"LangFlow invocation failed: {exc}")
    chain = PROMPT | llm
    message = chain.invoke({"order_json": json.dumps(order)})
    return message.content[0].text if message.content else ""


def build_alert(order: Dict[str, Any], summary: str) -> Dict[str, Any]:
    return {
        "event_id": order.get("event_id"),
        "ts": order.get("ts"),
        "domain": "orders",
        "title": "Potential risky order detected",
        "severity": "medium",
        "summary": summary,
        "next_steps": [
            "Verify payment instrument manually",
            "Contact customer to confirm the order details",
        ],
        "raw_ref": order,
    }


def main() -> None:
    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=True,
        auto_offset_reset="latest",
    )
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    llm = load_llm()
    for message in consumer:
        order = message.value
        if not isinstance(order, dict):
            continue
        if not is_anomalous(order):
            continue
        summary = build_summary(order, llm)
        alert = build_alert(order, summary)
        producer.send(ALERT_TOPIC, alert)
        producer.flush()


if __name__ == "__main__":
    main()
