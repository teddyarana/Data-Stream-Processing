"""Configuration commune (surchargeable par variables d'environnement)."""

import os
from pathlib import Path

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "train-delays")
FEED_URL = os.getenv(
    "GTFS_RT_URL",
    "https://proxy.transport.data.gouv.fr/resource/sncf-gtfs-rt-trip-updates",
)
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "60"))  # secondes entre 2 appels API
GTFS_DIR = Path(os.getenv("GTFS_DIR", Path(__file__).resolve().parent.parent))
