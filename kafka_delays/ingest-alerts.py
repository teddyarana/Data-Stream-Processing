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
file_routes = open("../sncf_info/routes.txt", encoding="utf-8")
for row in csv.DictReader(file_routes):
    route_names[row["route_id"]] = row["route_short_name"] + " " + row["route_long_name"]

train_routes = {}
file_trips = open("../sncf_info/trips.txt", encoding="utf-8")
for row in csv.DictReader(file_trips):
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

        trips = []
        stops = []
        route_ids = []
        route_list_names = []
        for informed in alert.informed_entity:
            if informed.HasField("trip"):
                trip_id = informed.trip.trip_id
                trips.append(trip_id)

                number = trip_id.split("F")[0]
                number = re.sub(r"\D", "", number)
                route_id = train_routes.get(number, "")
                if route_id != "" and route_id not in route_ids:
                    route_ids.append(route_id)
                    route_list_names.append(route_names.get(route_id, "$$$"))
            if informed.stop_id != "":
                stop_name = stop_names.get(informed.stop_id, informed.stop_id)
                if stop_name not in stops:
                    stops.append(stop_name)

        cause = gtfs_realtime_pb2.Alert.Cause.Name(alert.cause)
        severity = gtfs_realtime_pb2.Alert.SeverityLevel.Name(alert.severity_level)

        output = {"id": entity.id, "header": header, "description": description, "cause": cause, "severity": severity, "trips": trips, "stops": stops, "route_ids": route_ids, "route_names": route_list_names, "start": start, "end": end}
        message = json.dumps(output)

        if already_sent.get(entity.id) == message:
            continue

        already_sent[entity.id] = message
        producer.send(topic_name, message)
        count += 1

    print("Sending {} alerts (message {}) to topic: {}".format(count, i, topic_name))
    i += 1
    time.sleep(60)
