import csv
import json
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

DATASET = "smart_meter_data.csv"

with open(DATASET, newline="") as f:
    reader = csv.DictReader(f)

    for row in reader:
        event = {
            "timestamp": row["Timestamp"],
            "electricity_consumed": float(row["Electricity_Consumed"]),
            "temperature": float(row["Temperature"]),
            "humidity": float(row["Humidity"]),
            "wind_speed": float(row["Wind_Speed"]),
            "avg_past_consumption": float(row["Avg_Past_Consumption"])
        }

        producer.send("smartmeter-events", value=event)
        print("sent:", event)

        time.sleep(0.5)

producer.flush()