from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9094',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

COMMODITIES = [
    {"name": "CRUDE_OIL", "unit": "BBL", "base_price": 78.45},
    {"name": "NATURAL_GAS", "unit": "MMBTU", "base_price": 2.34},
    {"name": "BRENT_CRUDE", "unit": "BBL", "base_price": 82.10},
    {"name": "GASOLINE", "unit": "GAL", "base_price": 2.45},
    {"name": "HEATING_OIL", "unit": "GAL", "base_price": 2.89},
    {"name": "POWER", "unit": "MWH", "base_price": 45.20},
]

COUNTERPARTIES = [
    "Shell Trading",
    "BP Energy",
    "ExxonMobil Trading",
    "Chevron Trading",
    "Vitol Group",
    "Trafigura",
    "Gunvor Group",
    "Unknown Counterparty",
]

TRADERS = [
    "John Smith",
    "Sarah Johnson",
    "Michael Chen",
    "Emma Williams",
    "James Brown",
]

TRADE_STATUS = ["VALIDATED", "PENDING", "AMENDED", "CANCELLED"]

trade_counter = 1000

def generate_trade():
    global trade_counter
    trade_counter += 1
    commodity = random.choice(COMMODITIES)
    price = round(commodity['base_price'] + random.uniform(-2, 2), 4)
    volume = random.randint(1000, 100000)
    return {
        "tran_num": trade_counter,
        "trade_date": datetime.utcnow().strftime("%Y-%m-%d"),
        "commodity": commodity['name'],
        "unit": commodity['unit'],
        "volume": volume,
        "price": price,
        "notional": round(price * volume, 2),
        "counterparty": random.choice(COUNTERPARTIES),
        "trader": random.choice(TRADERS),
        "status": random.choice(TRADE_STATUS),
        "desk": random.choice(["CRUDE", "GAS", "POWER", "REFINED"]),
        "source": "ENDUR",
        "timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    }

def generate_position(trade):
    return {
        "position_id": "POS-" + str(trade['tran_num']),
        "commodity": trade['commodity'],
        "desk": trade['desk'],
        "volume": trade['volume'],
        "unit": trade['unit'],
        "mark_to_market": round(trade['notional'] * random.uniform(0.95, 1.05), 2),
        "pnl": round(random.uniform(-50000, 50000), 2),
        "source": "ENDUR",
        "timestamp": trade['timestamp']
    }

print("Endur ETRM Simulator Starting")
print("Streaming energy trades to Kafka")
print("Press CTRL+C to stop")

while True:
    trade = generate_trade()
    position = generate_position(trade)
    producer.send('endur-trades', value=trade)
    producer.send('endur-positions', value=position)
    print("TRADE | " + str(trade['tran_num']) + " | " + trade['commodity'] + " | Vol: " + str(trade['volume']) + " | Price: $" + str(trade['price']) + " | " + trade['counterparty'] + " | " + trade['status'])
    time.sleep(1)
