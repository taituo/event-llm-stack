FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py ./

ENV KAFKA_BOOTSTRAP=kafka:9092 \
    ORDERS_INPUT_TOPIC=orders.raw \
    ORDERS_ALERT_TOPIC=alerts.orders \
    BEDROCK_MODEL_ID=anthropic.claude-3-haiku-20240307-v1:0

CMD ["python", "app.py"]
