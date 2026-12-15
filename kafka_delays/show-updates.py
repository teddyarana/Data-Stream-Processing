from kafka import KafkaConsumer
import json
import time

topic_name = "sncf-delays"

consumer = KafkaConsumer(topic_name, bootstrap_servers="localhost:9092")

last_status = {}

for message in consumer:
    new_data = json.loads(message.value)
    trip_id = new_data["trip_id"]

    if new_data["canceled"]:
        delay_text = "canceled"
    else:
        delay_text = str(new_data["delay"] // 60) + " min"

    status = new_data["stop_name"] + " | " + delay_text

    if last_status.get(trip_id) == status:
        continue

    if trip_id in last_status:
        print("[{}] Updated train : ".format(time.strftime("%H:%M", time.localtime(message.timestamp / 1000))), trip_id,"|",new_data["route"], "|", status)
    else:
        print("[{}] New train : ".format(time.strftime("%H:%M", time.localtime(message.timestamp / 1000))), trip_id,"|",new_data["route"], "|", status)
    last_status[trip_id] = status
