from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9094',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Real Bloomberg ticker symbols used by banks and brokers
EQUITIES = [
    {"ticker": "AAPL US Equity", "name": "Apple Inc", "price": 178.50},
    {"ticker": "GOOGL US Equity", "name": "Alphabet Inc", "price": 141.20},
    {"ticker": "JPM US Equity", "name": "JPMorgan Chase", "price": 198.30},
    {"ticker": "GS US Equity", "name": "Goldman Sachs", "price": 389.50},
    {"ticker": "MS US Equity", "name": "Morgan Stanley", "price": 91.20},
    {"ticker": "BAC US Equity", "name": "Bank of America", "price": 38.50},
    {"ticker": "XOM US Equity", "name": "ExxonMobil", "price": 108.30},
    {"ticker": "CVX US Equity", "name": "Chevron", "price": 152.40},
]

FX_PAIRS = [
    {"pair": "EURUSD", "rate": 1.0875},
    {"pair": "GBPUSD", "rate": 1.2650},
    {"pair": "USDJPY", "rate": 149.50},
    {"pair": "USDNGN", "rate": 1580.00},
    {"pair": "USDCAD", "rate": 1.3580},
    {"pair": "AUDUSD", "rate": 0.6520},
]

NEWS_EVENTS = [
    "Federal Reserve holds interest rates steady",
    "Oil prices surge on OPEC supply cut decision",
    "JPMorgan reports record quarterly profits",
    "Goldman Sachs warns of recession risk",
    "ExxonMobil announces major Houston expansion",
    "SEC investigates unusual trading activity",
    "Chevron completes Hess acquisition",
    "Bank of America raises dividend by 15 percent",
]

def generate_price(base_price):
    change = random.uniform(-0.5, 0.5)
    return round(base_price + change, 4)

def generate_fx_rate(base_rate):
    change = random.uniform(-0.001, 0.001)
    return round(base_rate + change, 4)

print("Bloomberg Feed Simulator Starting...")
print("Streaming live market data to Kafka...")
print("Press CTRL+C to stop\n")

tick = 0

while True:
    tick += 1
    timestamp = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    # Stream equity prices
    for stock in EQUITIES:
        price = generate_price(stock['price'])
        stock['price'] = price

        price_event = {
            "ticker": stock['ticker'],
            "name": stock['name'],
            "price": price,
            "bid": round(price - 0.01, 4),
            "ask": round(price + 0.01, 4),
            "volume": random.randint(1000, 50000),
            "currency": "USD",
            "source": "BLOOMBERG",
            "event_type": "PRICE_UPDATE",
            "timestamp": timestamp
        }
        producer.send('bloomberg-prices', value=price_event)

    # Stream FX rates
    for fx in FX_PAIRS:
        rate = generate_fx_rate(fx['rate'])
        fx['rate'] = rate

        fx_event = {
            "pair": fx['pair'],
            "rate": rate,
            "bid": round(rate - 0.0001, 4),
            "ask": round(rate + 0.0001, 4),
            "source": "BLOOMBERG",
            "event_type": "FX_UPDATE",
            "timestamp": timestamp
        }
        producer.send('bloomberg-fx', value=fx_event)

    # Send news every 10 ticks
    if tick % 10 == 0:
        news_event = {
            "headline": random.choice(NEWS_EVENTS),
            "source": "BLOOMBERG NEWS",
            "event_type": "NEWS",
            "impact": random.choice(["HIGH", "MEDIUM", "LOW"]),
            "timestamp": timestamp
        }
        producer.send('bloomberg-news', value=news_event)
        print("NEWS: " + news_event['headline'])

    print("Tick " + str(tick) + " - Streamed " + str(len(EQUITIES)) + " stocks and " + str(len(FX_PAIRS)) + " FX pairs")
    time.sleep(1)

