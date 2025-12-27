from kafka import KafkaProducer
import json
import time
import random
import uuid

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

pages = ["home", "search", "product", "checkout"]

while True:
    event = {
        "event_id": str(uuid.uuid4()),
        "user_id": random.randint(1, 5000),
        "page": random.choice(pages),
        "timestamp": int(time.time() * 1000)
    }
    producer.send("clickstream", event)
    time.sleep(0.05)
