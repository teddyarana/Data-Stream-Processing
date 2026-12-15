import chromadb
import time

client = chromadb.HttpClient(host="localhost", port=8000)
collection = client.get_or_create_collection("alerts")

print("Ask a question about the alerts (Ctrl+C to quit)")

while True:
    question = input("Question : ")
    if question.strip() == "":
        continue

    now = int(time.time())
    results = collection.query(
        query_texts=[question],
        n_results=3,
        where={"$or": [{"end": 0}, {"end": {"$gt": now}}]}
    )

    if len(results["ids"][0]) == 0:
        print("No alert found")
        continue

    for i in range(len(results["ids"][0])):
        metadata = results["metadatas"][0][i]
        distance = results["distances"][0][i]
        document = results["documents"][0][i]

        print("")
        print("{} | distance {} | {} | {} | {}".format(i + 1, round(distance, 3), metadata["route_name"], metadata["trip_id"], metadata["cause"]))
        print(document[:400])
    print("")
