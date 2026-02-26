from kafka import KafkaConsumer, KafkaProducer
import json
import time
from collections import defaultdict

consumer = KafkaConsumer(
    'credit-card-transactions',
    bootstrap_servers='localhost:9094',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='fraud-detector'
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9094',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

user_activity = defaultdict(list)

def check_fraud(txn):
    reasons = []

    # Rule 1: Large amount
    if txn['amount'] > 8000:
        reasons.append(f"LARGE AMOUNT: ${txn['amount']}")

    # Rule 2: Suspicious merchant
    suspicious = ["Casino Vegas", "Unknown Merchant", "ATM Withdrawal"]
    if txn['merchant'] in suspicious:
        reasons.append(f"SUSPICIOUS MERCHANT: {txn['merchant']}")

    # Rule 3: Velocity check
    card = txn['card_number']
    now = time.time()
    user_activity[card] = [t for t in user_activity[card] if now - t < 10]
    user_activity[card].append(now)
    if len(user_activity[card]) >= 3:
        reasons.append(f"VELOCITY: {len(user_activity[card])} transactions in 10 seconds")

    return reasons

print("🔍 Fraud Detection Engine running...")
print("   Watching every credit card transaction...\n")

for message in consumer:
    txn = message.value
    reasons = check_fraud(txn)

    if reasons:
        alert = {
            "transaction_id": txn['transaction_id'],
            "cardholder": txn['cardholder'],
            "card_number": txn['card_number'],
            "amount": txn['amount'],
            "merchant": txn['merchant'],
            "location": txn['location'],
            "fraud_reasons": reasons,
            "severity": "HIGH" if len(reasons) > 1 else "MEDIUM"
        }
        producer.send('fraud-alerts', value=alert)
        print(f"  🚨 FRAUD ALERT [{alert['severity']}] — {txn['cardholder']}")
        print(f"     Amount  : ${txn['amount']}")
        print(f"     Merchant: {txn['merchant']}")
        print(f"     Reasons : {reasons}\n")
    else:
        print(f"  ✅ OK — ${txn['amount']} at {txn['merchant']}")
