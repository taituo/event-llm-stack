FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py ./

ENV KAFKA_BOOTSTRAP=kafka:9092 \
    ORDERS_TOPIC=orders.raw

CMD ["python", "app.py"]
