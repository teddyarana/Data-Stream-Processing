import chromadb
import time

client = chromadb.HttpClient(host="localhost", port=8000)
collection = client.get_or_create_collection("alerts")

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
    print("")
