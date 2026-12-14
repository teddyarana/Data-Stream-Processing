import chromadb

client = chromadb.PersistentClient(path="./chroma_db")
print(client.list_collections())

col = client.get_collection("alerts")

print(col.count())   # nombre d'éléments
print(col.peek())    # aperçu des 10 premiers éléments

tout = col.get()     # tout récupérer (ids, documents, metadatas)
for id_, doc, meta in zip(tout["ids"], tout["documents"], tout["metadatas"]):
    print(id_, "|", doc, "|", meta)
