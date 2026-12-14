import chromadb
from kafka import KafkaConsumer
import json

from datetime import datetime
from zoneinfo import ZoneInfo

topic_name = "sncf-alerts"

consumer = KafkaConsumer(topic_name, bootstrap_servers="localhost:9092")

client = chromadb.PersistentClient(path="../rag/chroma_db")
collection = client.get_or_create_collection("alerts")


for message in consumer:
    new_data = json.loads(message.value)
    line_id=new_data["id"]+str(int(datetime.now(ZoneInfo("Europe/Paris")).timestamp()))
    collection.add(
        documents=["The train number is "+new_data["id"] + ". The reason is that" + new_data["header"] + " " + new_data["description"]],
        ids=[line_id],
        metadatas=[{"id":new_data["id"],"timestamp": int(datetime.now(ZoneInfo("Europe/Paris")).timestamp()),"cause": new_data["cause"],"severity": new_data["severity"]}]
    )

    print("New alert : ", line_id, "|", new_data["description"], "|", new_data["cause"], "|", len(new_data["trips"]), "trains concerned")

