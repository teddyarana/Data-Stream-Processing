from kafka import KafkaConsumer
import json
import time

topic_name = "sncf-alerts"

consumer = KafkaConsumer(topic_name, bootstrap_servers="localhost:9092")

seen_alerts = []

for message in consumer:
    new_data = json.loads(message.value)

    if new_data["id"] in seen_alerts:
        print("[{}] Updated alert : ".format(time.strftime("%H:%M", time.localtime(message.timestamp / 1000))), new_data["header"])
    else:
        seen_alerts.append(new_data["id"])
        print("[{}]".format(time.strftime("%H:%M", time.localtime(message.timestamp / 1000))), new_data)
