from kafka import KafkaConsumer, KafkaProducer
from sklearn.ensemble import IsolationForest
import json
import time
import numpy as np
from collections import defaultdict

consumer = KafkaConsumer(
    'credit-card-transactions',
    bootstrap_servers='localhost:9094',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='ai-fraud-detector'
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9094',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

model = IsolationForest(contamination=0.1, random_state=42)
transaction_history = []
user_activity = defaultdict(list)
MODEL_TRAINED = False

def extract_features(txn):
    hour = int(txn['timestamp'][11:13])
    amount = txn['amount']
    suspicious_merchants = ["Casino Vegas", "Unknown Merchant", "ATM Withdrawal"]
    is_suspicious = 1 if txn['merchant'] in suspicious_merchants else 0
    return [amount, hour, is_suspicious]

def check_rules(txn):
    reasons = []
    if txn['amount'] > 8000:
        reasons.append("LARGE AMOUNT: " + str(txn['amount']))
    suspicious = ["Casino Vegas", "Unknown Merchant", "ATM Withdrawal"]
    if txn['merchant'] in suspicious:
        reasons.append("SUSPICIOUS MERCHANT: " + txn['merchant'])
    card = txn['card_number']
    now = time.time()
    user_activity[card] = [t for t in user_activity[card] if now - t < 10]
    user_activity[card].append(now)
    if len(user_activity[card]) >= 3:
        reasons.append("VELOCITY: " + str(len(user_activity[card])) + " transactions in 10 seconds")
    return reasons

print("AI Fraud Detection Engine starting...")
print("Collecting transactions to train AI model...")
print("AI will activate after 50 transactions\n")

for message in consumer:
    txn = message.value
    features = extract_features(txn)
    transaction_history.append(features)

    if len(transaction_history) == 50:
        model.fit(transaction_history)
        MODEL_TRAINED = True
        print("AI MODEL TRAINED AND ACTIVE!\n")

    reasons = check_rules(txn)

    ai_flag = False
    if MODEL_TRAINED:
        prediction = model.predict([features])
        if prediction[0] == -1:
            ai_flag = True
            reasons.append("AI ANOMALY DETECTED")

    if reasons:
        alert = {
            "transaction_id": txn['transaction_id'],
            "cardholder": txn['cardholder'],
            "card_number": txn['card_number'],
            "amount": txn['amount'],
            "merchant": txn['merchant'],
            "location": txn['location'],
            "fraud_reasons": reasons,
            "ai_detected": ai_flag,
            "severity": "HIGH" if len(reasons) > 1 else "MEDIUM"
        }
        producer.send('fraud-alerts', value=alert)
        print("FRAUD ALERT - " + txn['cardholder'])
        print("Amount: " + str(txn['amount']))
        print("Merchant: " + txn['merchant'])
        print("Reasons: " + str(reasons) + "\n")
    else:
        status = "AI+OK" if MODEL_TRAINED else "training"
        print("OK [" + status + "] - " + str(txn['amount']) + " at " + txn['merchant'])
