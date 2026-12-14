from kafka import KafkaConsumer
import json

topic_name = "sncf-alerts"

consumer = KafkaConsumer(topic_name, bootstrap_servers="localhost:9092")

seen_alerts = []

for message in consumer:
    new_data = json.loads(message.value)

    if new_data["id"] in seen_alerts:
        print("Updated alert : ", new_data["header"])
    else:
        seen_alerts.append(new_data["id"])
        print("New alert : ", new_data["header"], "|", new_data["description"], "|", new_data["cause"], "|", len(new_data["trips"]), "trains concerned")
