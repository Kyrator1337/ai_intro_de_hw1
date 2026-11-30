import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

random.seed(42)

bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
topic = os.environ["KAFKA_TOPIC"]
count = int(os.environ["ORDERS_COUNT"])

statuses = ["new", "processing", "delivered", "cancelled"]
base_date = datetime(2026, 10, 1, tzinfo=timezone.utc)

producer = KafkaProducer(
    bootstrap_servers=bootstrap,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
)

futures = []
for i in range(count):
    order = {
        "order_id": str(uuid.uuid5(uuid.NAMESPACE_OID, f"order-{i}")),
        "order_date": (base_date + timedelta(minutes=i * 15)).isoformat(),
        "user_id": random.randint(1, 100),
        "amount": round(random.uniform(10, 10000), 2),
        "status": random.choice(statuses),
    }
    futures.append(producer.send(topic, key=order["order_id"], value=order))

producer.flush()
partitions = sorted({future.get().partition for future in futures})
producer.close()

print(f"Produced {count} orders to topic {topic}, partitions={partitions}")
