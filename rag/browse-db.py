import chromadb
import time

client = chromadb.HttpClient(host="localhost", port=8000)
collection = client.get_or_create_collection("alerts")


def load_all():
    rows = []
    offset = 0
    while True:
        batch = collection.get(include=["documents", "metadatas"], limit=500, offset=offset)
        if len(batch["ids"]) == 0:
            break
        for i in range(len(batch["ids"])):
            row = dict(batch["metadatas"][i])
            row["key"] = batch["ids"][i]
            row["document"] = batch["documents"][i]
            rows.append(row)
        offset += 500
    rows.sort(key=lambda row: row["timestamp"], reverse=True)
    return rows


def hour(timestamp):
    return time.strftime("%d/%m %H:%M", time.localtime(timestamp))


def show_list(rows):
    global shown
    shown = rows[:20]
    if len(rows) == 0:
        print("Nothing found")
        return
    for i in range(len(shown)):
        row = shown[i]
        print("{:>2} | {} | {} | {} | {}".format(i + 1, hour(row["timestamp"]), row["route_name"], row["trip_id"], row["cause"]))
    if len(rows) > 20:
        print("... {} more, refine the search".format(len(rows) - 20))
    print("Type a number to read the full alert")


def show_stats(rows):
    now = time.time()
    active = 0
    causes = {}
    routes = {}
    for row in rows:
        if row["start"] <= now and (row["end"] == 0 or row["end"] > now):
            active += 1
        causes[row["cause"]] = causes.get(row["cause"], 0) + 1
        routes[row["route_name"]] = routes.get(row["route_name"], 0) + 1

    print("{} documents, {} still active, {} expired".format(len(rows), active, len(rows) - active))
    if len(rows) > 0:
        print("From {} to {}".format(hour(rows[-1]["timestamp"]), hour(rows[0]["timestamp"])))
    print("Causes :")
    for cause in sorted(causes, key=causes.get, reverse=True):
        print("  {:>5} {}".format(causes[cause], cause))
    print("Routes :")
    for route in sorted(routes, key=routes.get, reverse=True)[:10]:
        print("  {:>5} {}".format(routes[route], route))


def show_one(row):
    print("")
    print("Key      : " + row["key"])
    print("Alert    : " + row["id"])
    print("Train    : " + row["trip_id"])
    print("Route    : " + row["route_name"] + " (" + row["route_id"] + ")")
    print("Message  : " + hour(row["timestamp"]))
    if row["start"] != 0:
        print("Start    : " + hour(row["start"]))
    if row["end"] != 0:
        print("End      : " + hour(row["end"]))
    print("Cause    : " + row["cause"] + " | severity " + row["severity"])
    print(row["document"])
    print("")


rows = load_all()
shown = []

print("{} documents loaded".format(len(rows)))
print("Commands : s stats | l latest | r <text> route | t <text> train | w <text> words in text | a active only | n reload | q quit | <number> read an alert")

while True:
    command = input("> ").strip()
    if command == "":
        continue

    if command == "q":
        break
    elif command == "s":
        show_stats(rows)
    elif command == "l":
        show_list(rows)
    elif command == "a":
        now = time.time()
        show_list([row for row in rows if row["start"] <= now and (row["end"] == 0 or row["end"] > now)])
    elif command == "n":
        rows = load_all()
        print("{} documents loaded".format(len(rows)))
    elif command.isdigit():
        number = int(command)
        if 1 <= number <= len(shown):
            show_one(shown[number - 1])
        else:
            print("No alert with this number in the last list")
    elif command[:2] == "r ":
        text = command[2:].lower()
        show_list([row for row in rows if text in row["route_name"].lower()])
    elif command[:2] == "t ":
        text = command[2:].lower()
        show_list([row for row in rows if text in row["trip_id"].lower()])
    elif command[:2] == "w ":
        text = command[2:].lower()
        show_list([row for row in rows if text in row["document"].lower()])
    else:
        print("Unknown command")
