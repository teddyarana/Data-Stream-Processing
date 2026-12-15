import csv

routes_to_keep = 10

trips_per_route = {}
file_trips = open("../sncf_info/trips.txt", encoding="utf-8")
for row in csv.DictReader(file_trips):
    route_id = row["route_id"]
    if route_id not in trips_per_route:
        trips_per_route[route_id] = 0
    trips_per_route[route_id] += 1

ranking = []
for route_id in trips_per_route:
    ranking.append([trips_per_route[route_id], route_id])
ranking.sort(reverse=True)

kept = []
for elt in ranking[:routes_to_keep]:
    kept.append(elt[1])

file_routes = open("../sncf_info/routes.txt", encoding="utf-8")
reader = csv.DictReader(file_routes)
rows = {}
for row in reader:
    rows[row["route_id"]] = row

file_small = open("../sncf_info/routes_small.txt", "w", encoding="utf-8", newline="")
writer = csv.DictWriter(file_small, fieldnames=reader.fieldnames)
writer.writeheader()
for route_id in kept:
    if route_id in rows:
        writer.writerow(rows[route_id])
file_small.close()

print("{} routes kept out of {}".format(len(kept), len(rows)))
