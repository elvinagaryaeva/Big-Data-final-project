import time
import json
import random
import sys
from kafka import KafkaProducer
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    max_block_ms=5000
)

topic = 'iot_events'

print("Генератор запущен. Отправка сообщений в топик iot_events...", flush=True)

while True:
    event = {
        "deviceTypeId": random.randint(1, 3),
        "eventTime": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "temperature": round(random.uniform(15.0, 35.0), 2),
        "humidity": round(random.uniform(30.0, 90.0), 2)
    }
    producer.send(topic, value=event)
    producer.flush()
    print(f"Отправлено: {event}", flush=True)
    time.sleep(1)