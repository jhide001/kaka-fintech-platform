from kafka import KafkaProducer
from faker import Faker
import json
import time
import random

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers='localhost:9094',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

MERCHANTS = [
    "Amazon", "Walmart", "Shell Gas Station",
    "Apple Store", "Netflix", "Unknown Merchant",
    "ATM Withdrawal", "Casino Vegas", "Luxury Jewelers"
]

def generate_transaction():
    return {
        "transaction_id": fake.uuid4(),
        "cardholder": fake.name(),
        "card_number": fake.credit_card_number(),
        "amount": round(random.uniform(1, 12000), 2),
        "merchant": random.choice(MERCHANTS),
        "location": fake.city(),
        "timestamp": fake.iso8601()
    }

print("💳 Credit Card Simulator running...")
print("   Sending transactions to Kafka...")
print("   Press CTRL+C to stop\n")

while True:
    txn = generate_transaction()
    producer.send('credit-card-transactions', value=txn)
    print(f"  💳 ${txn['amount']} at {txn['merchant']} — {txn['cardholder']}")
    time.sleep(0.5)
