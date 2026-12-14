from kafka import KafkaConsumer
import json

topic_name = "sncf-delays"

consumer = KafkaConsumer(topic_name, bootstrap_servers="localhost:9092")

late_trips = []

for message in consumer:
    new_data = json.loads(message.value)
    trip_id = new_data["trip_id"]
    route = new_data["route"]

    if new_data["canceled"]:
        if trip_id not in late_trips:
            late_trips.append(trip_id)
            print("Warning ! Canceled train : ", route)

    elif new_data["delay"] >= 1800:
        if trip_id not in late_trips:
            late_trips.append(trip_id)
            print("Warning ! Late train : ", route, new_data["delay"] // 60, "min")

    else:
        if trip_id in late_trips:
            late_trips.remove(trip_id)
            print("Back to normal : ", route)
