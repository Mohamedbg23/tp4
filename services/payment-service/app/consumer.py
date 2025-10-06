import os, json, time, sys
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
TOPIC = os.getenv("ORDERS_TOPIC", "orders")
GROUP_ID = os.getenv("GROUP_ID", "payment-service")

def run():
    while True:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id=GROUP_ID,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            print(f"[payment-service] Listening on '{TOPIC}'...")
            for msg in consumer:
                order = msg.value
                if isinstance(order, dict) and order.get("status") == "created":
                    print(f"[payment-service] 💳 Payment triggered for order {order.get('id')} ({order.get('item')})")
                else:
                    print(f"[payment-service] Ignored message: {order}")
        except Exception as e:
            print(f"[payment-service] Kafka not ready or connection lost: {e}", file=sys.stderr)
            time.sleep(3)

if __name__ == "__main__":
    run()
