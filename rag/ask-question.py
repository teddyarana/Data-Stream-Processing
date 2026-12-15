import chromadb
import csv
import os
import re
import requests
import time

model_name = "gemini-flash-lite-latest"
api_key = os.environ.get("GEMINI_API_KEY", "")

candidates = 20
age_weight = 0.02

known_trains = set()
file_trips = open("../sncf_info/trips.txt", encoding="utf-8")
for row in csv.DictReader(file_trips):
    known_trains.add(row["trip_headsign"])

client = chromadb.HttpClient(host="localhost", port=8000)
collection = client.get_or_create_collection("alerts")



def write_answer(question, documents):
    context = ""
    for i in range(len(documents)):
        context += "Alert {} : {}\n".format(i + 1, documents[i])

    prompt = "Answer the question using only the alerts below, in a few short sentences. If they do not contain the answer, say so.\n\n" + context + "\nQuestion : " + question

    url = "https://generativelanguage.googleapis.com/v1beta/models/" + model_name + ":generateContent"
    response = requests.post(url, headers={"x-goog-api-key": api_key}, json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"maxOutputTokens": 4096}}, timeout=60)
    if response.status_code == 404:
        listing = requests.get("https://generativelanguage.googleapis.com/v1beta/models?pageSize=200", headers={"x-goog-api-key": api_key}, timeout=30)
        names = []
        for model in listing.json().get("models", []):
            if "generateContent" in model.get("supportedGenerationMethods", []):
                names.append(model["name"].replace("models/", ""))
        raise Exception("model {} not found, models available with your key : {}".format(model_name, ", ".join(names)))
    response.raise_for_status()
    candidate = response.json()["candidates"][0]
    answer = ""
    for part in candidate.get("content", {}).get("parts", []):
        answer += part.get("text", "")
    if candidate.get("finishReason", "STOP") != "STOP":
        answer += "\n[answer stopped : " + candidate.get("finishReason") + "]"
    return answer


keyword_search = True

print("Ask a question about the alerts (Ctrl+C to quit, /keyword to turn the train search on or off)")

while True:
    question = input("Question : ")
    if question.strip() == "":
        continue

    if question.strip() == "/keyword":
        keyword_search = not keyword_search
        if keyword_search:
            print("Train search by keyword : ON")
        else:
            print("Train search by keyword : OFF")
        continue

    try:
        total = collection.count()
    except Exception as error:
        print("Chroma server not reachable : {}".format(error))
        continue

    if total == 0:
        print("The collection is empty, embed-alerts has not indexed anything yet")
        continue

    now = int(time.time())
    active = {"$and": [{"start": {"$lte": now}}, {"$or": [{"end": 0}, {"end": {"$gt": now}}]}]}

    try:
        active_alerts = collection.get(where=active, include=["documents", "metadatas"])
    except Exception as error:
        print("Search failed : {}".format(error))
        continue

    if len(active_alerts["ids"]) == 0:
        print("No active alert found ({} documents in the collection, all expired)".format(total))
        continue

    words = re.findall(r"[A-Za-z0-9]+", question.upper())
    numbers = [word for word in words if word.isdigit() and len(word) >= 3]
    codes = [word for word in words if len(word) >= 5 and re.search(r"\d", word) and re.search(r"[A-Z]", word)]
    if not keyword_search:
        numbers = []
        codes = []

    matched = []
    for i in range(len(active_alerts["ids"])):
        metadata = active_alerts["metadatas"][i]
        trip_id = metadata["trip_id"].upper()
        train_number = re.sub(r"\D", "", trip_id.split("F")[0])

        found = train_number in numbers
        for code in codes:
            if code in trip_id:
                found = True

        if found:
            matched.append((-metadata["timestamp"], -metadata["start"], metadata, active_alerts["documents"][i]))

    matched.sort(key=lambda item: (item[0], item[1]))

    ranked = []
    matched_trips = []
    for item in matched[:3]:
        ranked.append(("train match", item[2], item[3]))
        matched_trips.append(item[2]["trip_id"])

    asked_trains = []
    for number in numbers:
        if number in known_trains:
            asked_trains.append(number)
    for code in codes:
        number = re.sub(r"\D", "", code.split("F")[0])
        if number in known_trains and number not in asked_trains:
            asked_trains.append(number)

    if len(matched) == 0 and len(asked_trains) > 0:
        print("Train {} is known but has no active alert".format(", ".join(asked_trains)))
        continue

    if len(ranked) < 3:
        try:
            results = collection.query(query_texts=[question], n_results=candidates, where=active)
        except Exception as error:
            print("Search failed : {}".format(error))
            continue

        similar = []
        for i in range(len(results["ids"][0])):
            metadata = results["metadatas"][0][i]
            if metadata["trip_id"] in matched_trips:
                continue
            distance = results["distances"][0][i]
            age_hours = (now - metadata["timestamp"]) // 60 / 60
            score = round(distance + age_weight * age_hours, 2)
            similar.append((score, -metadata["start"], distance, metadata, results["documents"][0][i]))

        similar.sort(key=lambda item: (item[0], item[1]))
        for item in similar[:3 - len(ranked)]:
            ranked.append(("score {} (distance {})".format(item[0], round(item[2], 3)), item[3], item[4]))

    for i in range(len(ranked)):
        label, metadata, document = ranked[i]

        print("")
        print("{} | {} | {} | {} | {} | {}".format(i + 1, time.strftime("%H:%M", time.localtime(metadata["timestamp"])), label, metadata["route_name"], metadata["trip_id"], metadata["cause"]))
        print(document[:400])

    try:
        answer = write_answer(question, [item[2] for item in ranked])
        print("")
        print("Answer : " + answer)
    except Exception as error:
        print("")
        print("No answer written, is GEMINI_API_KEY set ? ({})".format(error))
    print("")
