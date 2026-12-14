from kafka import KafkaConsumer, KafkaProducer
import json

i = 0
topic_name_1 = "sncf-delays"
topic_name_2 = "delay-stats"

consumer = KafkaConsumer(topic_name_1, bootstrap_servers="localhost:9092")
producer = KafkaProducer(bootstrap_servers="localhost:9092", value_serializer=str.encode)

trips = {}

for message in consumer:
    
    new_data = json.loads(message.value)
    trips[new_data["trip_id"]] = new_data

    i += 1
    if i % 500 != 0:

        all_delays = []
        canceled = 0
        delays_by_route = {}

        for trip in trips.values():
            if trip["canceled"]:
                canceled += 1
            else:
                all_delays.append(trip["delay"])
                if trip["route"] not in delays_by_route:
                    delays_by_route[trip["route"]] = []
                delays_by_route[trip["route"]].append(trip["delay"])

        if len(all_delays) == 0:
            continue

        late = 0
        for delay in all_delays:
            if delay > 300:
                late += 1

        mean_delay = sum(all_delays) / len(all_delays) / 60
        max_delay = max(all_delays) / 60
        late_percent = 100 * late / len(all_delays)

        route_means = []
        for route in delays_by_route:
            delays = delays_by_route[route]
            route_means.append([sum(delays) / len(delays) / 60, route])
        route_means.sort(reverse=True)

        top_routes = []
        for elt in route_means[:5]:
            top_routes.append([elt[1], round(elt[0], 1)])

        stats = {
            "trips": len(trips),
            "canceled": canceled,
            "mean_delay_min": round(mean_delay, 1),
            "max_delay_min": round(max_delay),
            "late_percent": round(late_percent, 1),
            "top_routes": top_routes
        }

        response = json.dumps(stats)
        producer.send(topic_name_2, response)
        print("Sending message {} to topic: {}".format(response, topic_name_2))
