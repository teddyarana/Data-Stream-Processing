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
file_routes = open("../sncf_info/routes_small.txt", encoding="utf-8")
for row in csv.DictReader(file_routes):
    route_names[row["route_id"]] = row["route_short_name"] + " " + row["route_long_name"]

train_routes = {}
file_trips = open("../sncf_info/trips.txt", encoding="utf-8")
for row in csv.DictReader(file_trips):
    if row["route_id"] in route_names:
        train_routes[row["trip_headsign"]] = row["route_id"]

stop_names = {}
file_stops = open("../sncf_info/stops.txt", encoding="utf-8")
for row in csv.DictReader(file_stops):
    stop_names[row["stop_id"]] = row["stop_name"]

i = 0

while True:
    feed = gtfs_realtime_pb2.FeedMessage()
    response = requests.get(url, timeout=30)
    feed.ParseFromString(response.content)

    sent = 0
    ignored = 0

    for entity in feed.entity:
        if  entity.HasField("trip_update"):
            update = entity.trip_update
            trip_id = update.trip.trip_id

            number = trip_id.split("F")[0]
            number = re.sub(r"\D", "", number)
            route_id = train_routes.get(number, "")
            if route_id == "":
                ignored += 1
                continue
            route_name = route_names[route_id]

            canceled = update.trip.schedule_relationship == gtfs_realtime_pb2.TripDescriptor.CANCELED

            delay = None
            stop_id = ""
            if len(update.stop_time_update) > 0:
                stop = update.stop_time_update[0]
                stop_id = stop.stop_id
                if stop.HasField("departure"):
                    if stop.departure.delay>0:
                        delay = stop.departure.delay
                elif stop.HasField("arrival"):
                    if stop.arrival.delay>0:    
                        delay = stop.arrival.delay

            stop_name = stop_names.get(stop_id, stop_id)
            if stop_name == "":
                stop_name = "$$$"

            if delay is not None or  canceled:
                output = {"trip_id": trip_id, "route": route_name, "stop_id": stop_id, "stop_name": stop_name, "delay": delay, "canceled": canceled}
                producer.send(topic_name, json.dumps(output))
                sent += 1

    print("[{}] Cycle {} : {} sent to topic: {}, {} trains ignored (line not in routes_small)".format(time.strftime("%H:%M"), i, sent, topic_name, ignored))
    i += 1
    time.sleep(60)
