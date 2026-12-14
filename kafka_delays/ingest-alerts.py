import time
import csv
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

already_sent = {}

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
            if text.language == "fr":
                header = text.text

        if header == "":
            header = "$$$"

        description = ""
        for text in alert.description_text.translation:
            if text.language == "fr":
                description = text.text
        if description == "":
            description = "$$$"

        trips = []
        stops = []
        for informed in alert.informed_entity:
            if informed.HasField("trip"):
                trips.append(informed.trip.trip_id)
            if informed.stop_id != "":
                stop_name = stop_names.get(informed.stop_id, informed.stop_id)
                if stop_name not in stops:
                    stops.append(stop_name)

        cause = gtfs_realtime_pb2.Alert.Cause.Name(alert.cause)
        severity = gtfs_realtime_pb2.Alert.SeverityLevel.Name(alert.severity_level)

        output = {"id": entity.id, "header": header, "description": description, "cause": cause, "severity": severity, "trips": trips, "stops": stops, "start": start, "end": end}
        message = json.dumps(output)

        if already_sent.get(entity.id) == message:
            continue

        already_sent[entity.id] = message
        producer.send(topic_name, message)
        count += 1

    print("Sending {} alerts (message {}) to topic: {}".format(count, i, topic_name))
    i += 1
    time.sleep(60)
