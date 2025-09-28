FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py ./

ENV KAFKA_BOOTSTRAP=kafka:9092 \
    ALERT_TOPICS=alerts.orders,alerts.logs,alerts.sensors

CMD ["python", "app.py"]
