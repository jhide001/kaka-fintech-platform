from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer(
    "endur-trades",
    "endur-positions",
    bootstrap_servers="localhost:9094",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="etrm-risk-engine"
)

producer = KafkaProducer(
    bootstrap_servers="localhost:9094",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

BLOOMBERG_PRICES = {
    "CRUDE_OIL": 78.45,
    "NATURAL_GAS": 2.34,
    "BRENT_CRUDE": 82.10,
    "GASOLINE": 2.45,
    "HEATING_OIL": 2.89,
    "POWER": 45.20,
}

print("ETRM Risk Engine Running")
print("Monitoring Endur trades and positions")

for message in consumer:
    data = message.value
    topic = message.topic
    if topic == "endur-trades":
        bloomberg_price = BLOOMBERG_PRICES.get(data["commodity"], 0)
        if bloomberg_price > 0:
            variance_pct = abs((data["price"] - bloomberg_price) / bloomberg_price) * 100
            if variance_pct > 3:
                alert = {
                    "alert_type": "PRICE VARIANCE",
                    "tran_num": data["tran_num"],
                    "commodity": data["commodity"],
                    "variance_pct": round(variance_pct, 2),
                    "severity": "HIGH",
                    "message": data["commodity"] + " variance " + str(round(variance_pct, 2)) + "%",
                    "timestamp": data["timestamp"]
                }
                producer.send("endur-risk", value=alert)
                print("RISK ALERT | " + alert["alert_type"] + " | " + alert["message"])
            else:
                print("OK | Trade " + str(data["tran_num"]) + " | " + data["commodity"] + " | price OK")
        if data["counterparty"] == "Unknown Counterparty":
            alert = {
                "alert_type": "UNKNOWN COUNTERPARTY",
                "tran_num": data["tran_num"],
                "severity": "HIGH",
                "message": "Trade with unknown counterparty by " + data["trader"],
                "timestamp": data["timestamp"]
            }
            producer.send("endur-risk", value=alert)
            print("RISK ALERT | UNKNOWN COUNTERPARTY | " + data["trader"])
