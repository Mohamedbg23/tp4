#!/usr/bin/env python3
import json
import time
from kafka import KafkaProducer

# CONFIG: if you run this on the EC2 host use 'localhost:9092'.
# If you run this inside a Docker container use 'kafka:19092'.
BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC = 'orders'

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    linger_ms=10
)

def send_order(order):
    future = producer.send(TOPIC, value=order)
    # wait for send result (will raise if error)
    result = future.get(timeout=10)
    print("Sent:", order, "->", result)

if __name__ == '__main__':
    # send one sample message then a few more
    send_order({"id": 1, "item": "Laptop", "status": "created"})
    for i in range(2,5):
        send_order({"id": i, "item": f"Item-{i}", "status": "created"})
        time.sleep(0.3)
    producer.flush()
    producer.close()
