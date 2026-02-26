from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'bloomberg-prices',
    'bloomberg-fx',
    'bloomberg-news',
    bootstrap_servers='localhost:9094',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='bloomberg-consumer'
)

print("Bloomberg Consumer Running...")
print("Listening to prices, FX rates and news...\n")

for message in consumer:
    data = message.value
    topic = message.topic
    event_type = data.get('event_type', '')

    if topic == 'bloomberg-prices':
        print("STOCK  | " + data['ticker'] +
              " | Price: $" + str(data['price']) +
              " | Bid: $" + str(data['bid']) +
              " | Ask: $" + str(data['ask']) +
              " | Vol: " + str(data['volume']))

    elif topic == 'bloomberg-fx':
        print("FX     | " + data['pair'] +
              " | Rate: " + str(data['rate']) +
              " | Bid: " + str(data['bid']) +
              " | Ask: " + str(data['ask']))

    elif topic == 'bloomberg-news':
        print("\n*** NEWS ALERT ***")
        print("Headline : " + data['headline'])
        print("Impact   : " + data['impact'])
        print("Time     : " + data['timestamp'])
        print("******************\n")
