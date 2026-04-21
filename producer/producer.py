import json
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer

fake = Faker()

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "raw-payments"

users = [f"user_{i}" for i in range(1, 51)]
merchants = [
    "Amazon", "Walmart", "Target", "Apple", "Uber",
    "Airbnb", "Costco", "Starbucks", "Shell", "BestBuy"
]
currencies = ["USD"]
payment_methods = ["CARD", "WALLET", "BANK_TRANSFER"]
countries = ["US", "CA", "GB", "IN"]

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=50
)

def make_payment():
    amount = round(random.uniform(5, 500), 2)

    # inject occasional outliers
    if random.random() < 0.03:
        amount = round(random.uniform(2000, 5000), 2)

    status = "APPROVED" if random.random() < 0.92 else "DECLINED"

    return {
        "payment_id": str(uuid.uuid4()),
        "user_id": random.choice(users),
        "merchant": random.choice(merchants),
        "amount": amount,
        "currency": random.choice(currencies),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "status": status,
        "payment_method": random.choice(payment_methods),
        "country": random.choice(countries)
    }

if __name__ == "__main__":
    print(f"Producing to {TOPIC} on {BOOTSTRAP_SERVERS}")
    while True:
        event = make_payment()
        producer.send(TOPIC, event)
        print(event)
        time.sleep(0.2)