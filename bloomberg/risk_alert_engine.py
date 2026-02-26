from kafka import KafkaConsumer, KafkaProducer
import json
from datetime import datetime

consumer = KafkaConsumer(
    'bloomberg-prices',
    'bloomberg-fx',
    'bloomberg-news',
    bootstrap_servers='localhost:9094',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='risk-alert-engine'
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9094',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Store previous prices to calculate movement
previous_prices = {}
previous_fx = {}

def check_stock_risk(data):
    alerts = []
    ticker = data['ticker']
    current_price = data['price']

    if ticker in previous_prices:
        prev_price = previous_prices[ticker]
        change_pct = ((current_price - prev_price) / prev_price) * 100

        if change_pct <= -2.0:
            alerts.append({
                "alert_type": "STOCK DROP",
                "ticker": ticker,
                "name": data['name'],
                "previous_price": prev_price,
                "current_price": current_price,
                "change_pct": round(change_pct, 4),
                "severity": "HIGH" if change_pct <= -5.0 else "MEDIUM",
                "message": data['name'] + " dropped " + str(round(change_pct, 2)) + "%",
                "timestamp": data['timestamp']
            })

        if change_pct >= 2.0:
            alerts.append({
                "alert_type": "STOCK SURGE",
                "ticker": ticker,
                "name": data['name'],
                "previous_price": prev_price,
                "current_price": current_price,
                "change_pct": round(change_pct, 4),
                "severity": "MEDIUM",
                "message": data['name'] + " surged " + str(round(change_pct, 2)) + "%",
                "timestamp": data['timestamp']
            })

    previous_prices[ticker] = current_price
    return alerts

def check_fx_risk(data):
    alerts = []
    pair = data['pair']
    current_rate = data['rate']

    if pair in previous_fx:
        prev_rate = previous_fx[pair]
        change_pct = ((current_rate - prev_rate) / prev_rate) * 100

        if abs(change_pct) >= 0.5:
            alerts.append({
                "alert_type": "FX MOVE",
                "pair": pair,
                "previous_rate": prev_rate,
                "current_rate": current_rate,
                "change_pct": round(change_pct, 4),
                "severity": "HIGH" if abs(change_pct) >= 1.0 else "MEDIUM",
                "message": pair + " moved " + str(round(change_pct, 4)) + "%",
                "timestamp": data['timestamp']
            })

    previous_fx[pair] = current_rate
    return alerts

def check_news_risk(data):
    alerts = []
    if data['impact'] == 'HIGH':
        alerts.append({
            "alert_type": "HIGH IMPACT NEWS",
            "headline": data['headline'],
            "impact": data['impact'],
            "severity": "HIGH",
            "message": "High impact news: " + data['headline'],
            "timestamp": data['timestamp']
        })
    return alerts

print("Risk Alert Engine Running...")
print("Monitoring Bloomberg feed for risk events...\n")

for message in consumer:
    data = message.value
    topic = message.topic
    alerts = []

    if topic == 'bloomberg-prices':
        alerts = check_stock_risk(data)

    elif topic == 'bloomberg-fx':
        alerts = check_fx_risk(data)

    elif topic == 'bloomberg-news':
        alerts = check_news_risk(data)

    for alert in alerts:
        producer.send('risk-alerts', value=alert)
        print("\n*** RISK ALERT ***")
        print("Type     : " + alert['alert_type'])
        print("Severity : " + alert['severity'])
        print("Message  : " + alert['message'])
        print("Time     : " + alert['timestamp'])
        print("******************\n")
