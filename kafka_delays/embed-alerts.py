import chromadb
from kafka import KafkaConsumer
import hashlib
import json
import time

topic_name = "sncf-alerts"

consumer = KafkaConsumer(topic_name, bootstrap_servers="localhost:9092", group_id="embed-alerts", auto_offset_reset="earliest")

client = chromadb.HttpClient(host="localhost", port=8000)
collection = client.get_or_create_collection("alerts")

indexed = 0
skipped = 0

print("Reading topic {}".format(topic_name))

for message in consumer:
    new_data = json.loads(message.value)
    if "trip_id" not in new_data:
        skipped += 1
        if skipped % 500 == 0:
            print("{} old format messages skipped".format(skipped))
        continue


    if new_data["end"] != 0 and new_data["end"] < time.time() - 24 * 3600:
        continue

    text = "Updates on the train " + new_data["trip_id"] + " on the route " + new_data["route_name"] + ". The reason is that " + new_data["header"] + " " + new_data["description"]
    line_id = new_data["trip_id"] + "|" + hashlib.md5(text.encode()).hexdigest()

    collection.upsert(
        documents=[text],
        ids=[line_id],
        metadatas=[{"id": new_data["id"], "trip_id": new_data["trip_id"], "route_id": new_data["route_id"], "route_name": new_data["route_name"], "timestamp": message.timestamp // 1000, "start": new_data["start"], "end": new_data["end"], "cause": new_data["cause"], "severity": new_data["severity"]}]
    )

    print("[" + time.strftime("%H:%M", time.localtime(message.timestamp / 1000)) + "] Updates on the train " + new_data["trip_id"] + " on the route " + new_data["route_name"] + ". The reason is that " + new_data["header"] + " and more precisely, " + new_data["description"])