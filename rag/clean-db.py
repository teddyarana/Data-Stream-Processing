import chromadb
import time

max_age_hours = 24

client = chromadb.HttpClient(host="localhost", port=8000)
collection = client.get_or_create_collection("alerts")

limit = int(time.time()) - max_age_hours * 3600
old_alerts = {"$and": [{"end": {"$gt": 0}}, {"end": {"$lt": limit}}]}

before = collection.count()
to_delete = collection.get(where=old_alerts, include=[])["ids"]

if len(to_delete) > 0:
    collection.delete(ids=to_delete)

print("[{}] Cleaning : {} alerts ended for more than {} hours deleted, {} left (was {})".format(time.strftime("%H:%M"), len(to_delete), max_age_hours, collection.count(), before))
