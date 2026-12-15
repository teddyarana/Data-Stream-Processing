import chromadb
from kafka import KafkaConsumer
import hashlib
import json
import time

topic_name = "sncf-alerts"

consumer = KafkaConsumer(topic_name, bootstrap_servers="localhost:9092", auto_offset_reset="earliest")

client = chromadb.HttpClient(host="localhost", port=8000)
collection = client.get_or_create_collection("alerts")

topic_keys = {}
last_print = 0

while True:
    batch = consumer.poll(timeout_ms=1000)

    for partition in batch:
        for message in batch[partition]:
            if b'"trip_id"' not in message.value:
                continue
            new_data = json.loads(message.value)
            if new_data["end"] != 0 and new_data["end"] < time.time() - 24 * 3600:
                continue
            text = "Updates on the train " + new_data["trip_id"] + " on the route " + new_data["route_name"] + ". The reason is that " + new_data["header"] + " " + new_data["description"]
            key = new_data["trip_id"] + "|" + hashlib.md5(text.encode()).hexdigest()
            topic_keys[key] = new_data["id"]

    if time.time() - last_print < 10:
        continue
    last_print = time.time()

    try:
        embedded_keys = set(collection.get(include=[])["ids"])
    except Exception:
        print("[{}] Chroma server not reachable".format(time.strftime("%H:%M")))
        continue

    waiting_messages = 0
    waiting_alerts = set()
    for key in topic_keys:
        if key not in embedded_keys:
            waiting_messages += 1
            waiting_alerts.add(topic_keys[key])

    total = len(topic_keys)
    print("[{}] Waiting to be embedded : {} messages from {} alerts (embedded {} / {})".format(time.strftime("%H:%M"), waiting_messages, len(waiting_alerts), total - waiting_messages, total))
