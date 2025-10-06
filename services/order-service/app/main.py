import os, json, time
from fastapi import FastAPI
from pydantic import BaseModel
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
TOPIC = os.getenv("ORDERS_TOPIC", "orders")

app = FastAPI()
_producer = None

def get_producer(retries=30, delay=2):
    global _producer
    if _producer:
        return _producer
    last_exc = None
    for _ in range(retries):
        try:
            _producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                linger_ms=10,
            )
            return _producer
        except Exception as e:
            last_exc = e
            time.sleep(delay)
    raise last_exc

class OrderIn(BaseModel):
    id: int
    item: str

class OrderOut(BaseModel):
    id: int
    item: str
    status: str = "created"

@app.post("/orders", response_model=OrderOut, status_code=201)
def create_order(order: OrderIn):
    p = get_producer()
    event = {"id": order.id, "item": order.item, "status": "created", "event": "OrderCreated"}
    p.send(TOPIC, value=event).get(timeout=10)
    return {"id": order.id, "item": order.item, "status": "created"}
