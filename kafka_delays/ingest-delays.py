import time
import csv
import re
import json
import requests
from kafka import KafkaProducer
from google.transit import gtfs_realtime_pb2

url = "https://proxy.transport.data.gouv.fr/resource/sncf-gtfs-rt-trip-updates"
topic_name = "sncf-delays"

producer = KafkaProducer(bootstrap_servers="localhost:9092", value_serializer=str.encode)

route_names = {}
file_routes = open("../sncf_info/routes.txt", encoding="utf-8")
for row in csv.DictReader(file_routes):
    route_names[row["route_id"]] = row["route_short_name"] + " " + row["route_long_name"]

train_routes = {}
file_trips = open("../sncf_info/trips.txt", encoding="utf-8")
for row in csv.DictReader(file_trips):
    train_routes[row["trip_headsign"]] = row["route_id"]

i = 0

while True:
    feed = gtfs_realtime_pb2.FeedMessage()
    response = requests.get(url, timeout=30)
    feed.ParseFromString(response.content)

    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue

        update = entity.trip_update
        trip_id = update.trip.trip_id

        number = trip_id.split("F")[0]
        number = re.sub(r"\D", "", number)
        route_id = train_routes.get(number, "")
        route_name = route_names.get(route_id, trip_id)

        canceled = update.trip.schedule_relationship == gtfs_realtime_pb2.TripDescriptor.CANCELED

        delay = None
        if len(update.stop_time_update) > 0:
            stop = update.stop_time_update[0]
            if stop.HasField("departure"):
                delay = stop.departure.delay
            elif stop.HasField("arrival"):
                delay = stop.arrival.delay

        if delay is None and not canceled:
            continue

        output = {"trip_id": trip_id, "route": route_name, "delay": delay, "canceled": canceled}
        producer.send(topic_name, json.dumps(output))

    print("Sending message {} to topic: {}".format(i, topic_name))
    i += 1
    time.sleep(60)
