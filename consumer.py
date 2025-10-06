#!/usr/bin/env python3
import json
from kafka import KafkaConsumer

# CONFIG: same as producer
BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC = 'orders'
GROUP_ID = 'python-demo-group-1'

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset='earliest',   # read from the beginning if no committed offset
    enable_auto_commit=True,
    group_id=GROUP_ID,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print(f"Listening for messages on topic '{TOPIC}' (group: {GROUP_ID})... (CTRL-C to exit)")
try:
    for msg in consumer:
        print(f"Received: {msg.value} (partition={msg.partition}, offset={msg.offset})")
except KeyboardInterrupt:
    print("Stopped by user")
finally:
    consumer.close()
