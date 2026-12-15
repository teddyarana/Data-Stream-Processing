import time
import csv
import re
import html
import json
import requests
from kafka import KafkaProducer
from google.transit import gtfs_realtime_pb2

url = "https://proxy.transport.data.gouv.fr/resource/sncf-gtfs-rt-service-alerts"
topic_name = "sncf-alerts"

producer = KafkaProducer(bootstrap_servers="localhost:9092", value_serializer=str.encode)

stop_names = {}
file_stops = open("../sncf_info/stops.txt", encoding="utf-8")
for row in csv.DictReader(file_stops):
    stop_names[row["stop_id"]] = row["stop_name"]

route_names = {}
file_routes = open("../sncf_info/routes_small.txt", encoding="utf-8")
for row in csv.DictReader(file_routes):
    route_names[row["route_id"]] = row["route_short_name"] + " " + row["route_long_name"]

train_routes = {}
file_trips = open("../sncf_info/trips.txt", encoding="utf-8")
for row in csv.DictReader(file_trips):
    if row["route_id"] in route_names:
        train_routes[row["trip_headsign"]] = row["route_id"]

already_sent = {}


def clean_text(text):
    text = re.sub(r"</p>|</li>|</h3>|</tr>|<br\s*/?>", " ", text)
    text = re.sub(r"<[^>]+>", "", text)
    text = html.unescape(text)
    text = text.replace("\xa0", " ")
    text = re.sub(r"\s+", " ", text)
    return text.strip()


i = 0

while True:
    feed = gtfs_realtime_pb2.FeedMessage()
    response = requests.get(url, timeout=30)
    feed.ParseFromString(response.content)

    now = time.time()
    count = 0
    empty = 0
    no_train = 0
    no_route = 0

    for entity in feed.entity:
        alert = entity.alert

        start = 0
        end = 0
        if len(alert.active_period) > 0:
            start = alert.active_period[0].start
            end = alert.active_period[0].end

        if start > now:
            continue
        if end != 0 and end < now:
            continue

        header = ""
        for text in alert.header_text.translation:
            if text.language == "en":
                header = clean_text(text.text)

        if header == "":
            header = "$$$"

        description = ""
        for text in alert.description_text.translation:
            if text.language == "en":
                description = clean_text(text.text)
        if description == "":
            description = "$$$"

        if header == "$$$" and description == "$$$":
            empty += 1
            continue

        trips = []
        stops = []
        for informed in alert.informed_entity:
            if informed.HasField("trip") and informed.trip.trip_id not in trips:
                trips.append(informed.trip.trip_id)
            if informed.stop_id != "":
                stop_name = stop_names.get(informed.stop_id, informed.stop_id)
                if stop_name not in stops:
                    stops.append(stop_name)

        if len(trips) == 0:
            no_train += 1
            continue

        cause = gtfs_realtime_pb2.Alert.Cause.Name(alert.cause)
        severity = gtfs_realtime_pb2.Alert.SeverityLevel.Name(alert.severity_level)

        for trip_id in trips:
            number = trip_id.split("F")[0]
            number = re.sub(r"\D", "", number)
            route_id = train_routes.get(number, "")
            if route_id == "" or route_id not in route_names:
                no_route += 1
                continue
            route_name = route_names[route_id]

            output = {"id": entity.id, "trip_id": trip_id, "route_id": route_id, "route_name": route_name, "header": header, "description": description, "cause": cause, "severity": severity, "stops": stops, "start": start, "end": end}
            message = json.dumps(output)

            key = entity.id + "|" + trip_id
            if already_sent.get(key) == message:
                continue

            already_sent[key] = message
            producer.send(topic_name, message)
            count += 1

    print("[{}] Cycle {} : {} messages sent to topic: {}".format(time.strftime("%H:%M"), i, count, topic_name))
    print("[{}] Ignored : {} empty alerts, {} alerts without train, {} messages without line".format(time.strftime("%H:%M"), empty, no_train, no_route))
    i += 1
    time.sleep(60)
