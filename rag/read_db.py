import chromadb

client = chromadb.HttpClient(host="localhost", port=8000)
print(client.list_collections())

col = client.get_collection("alerts")

print(col.count())
print(col.peek())

tout = col.get(limit=20)
for id_, doc, meta in zip(tout["ids"], tout["documents"], tout["metadatas"]):
    print(id_, "|", doc[:150], "|", meta)
