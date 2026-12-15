import chromadb
import os
import requests
import time

model_name = "gemini-flash-lite-latest"
api_key = os.environ.get("GEMINI_API_KEY", "")

client = chromadb.HttpClient(host="localhost", port=8000)
collection = client.get_or_create_collection("alerts")



def write_answer(question, documents):
    context = ""
    for i in range(len(documents)):
        context += "Alert {} : {}\n".format(i + 1, documents[i])

    prompt = "Answer the question using only the alerts below. If they do not contain the answer, say so.\n\n" + context + "\nQuestion : " + question

    url = "https://generativelanguage.googleapis.com/v1beta/models/" + model_name + ":generateContent"
    response = requests.post(url, headers={"x-goog-api-key": api_key}, json={"contents": [{"parts": [{"text": prompt}]}]}, timeout=60)
    if response.status_code == 404:
        listing = requests.get("https://generativelanguage.googleapis.com/v1beta/models?pageSize=200", headers={"x-goog-api-key": api_key}, timeout=30)
        names = []
        for model in listing.json().get("models", []):
            if "generateContent" in model.get("supportedGenerationMethods", []):
                names.append(model["name"].replace("models/", ""))
        raise Exception("model {} not found, models available with your key : {}".format(model_name, ", ".join(names)))
    response.raise_for_status()
    return response.json()["candidates"][0]["content"]["parts"][0]["text"]


print("Ask a question about the alerts (Ctrl+C to quit)")

while True:
    question = input("Question : ")
    if question.strip() == "":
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
    try:
        results = collection.query(
            query_texts=[question],
            n_results=3,
            where={"$or": [{"end": 0}, {"end": {"$gt": now}}]}
        )
    except Exception as error:
        print("Search failed : {}".format(error))
        continue

    if len(results["ids"][0]) == 0:
        print("No active alert found ({} documents in the collection, all expired)".format(total))
        continue

    for i in range(len(results["ids"][0])):
        metadata = results["metadatas"][0][i]
        distance = results["distances"][0][i]
        document = results["documents"][0][i]

        print("")
        print("{} | distance {} | {} | {} | {}".format(i + 1, round(distance, 3), metadata["route_name"], metadata["trip_id"], metadata["cause"]))
        print(document[:400])

    try:
        answer = write_answer(question, results["documents"][0])
        print("")
        print("Answer : " + answer)
    except Exception as error:
        print("")
        print("No answer written, is GEMINI_API_KEY set ? ({})".format(error))
    print("")
