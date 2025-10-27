import json
import time
from google.cloud import pubsub_v1
from google.api_core.exceptions import NotFound, AlreadyExists
from dotenv import load_dotenv
import os
import requests

load_dotenv()

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
TOPIC_ID = os.getenv("TOPIC_NAME")

topic_path = f"projects/{PROJECT_ID}/topics/{TOPIC_ID}"

publisher = pubsub_v1.PublisherClient()

try:
    publisher.get_topic(request={"topic": topic_path})
    print(f"✔ Tópico existe: {topic_path}")
except NotFound:
    publisher.create_topic(name=topic_path)
    print(f"🆕 Tópico criado: {topic_path}")

def fetch_bacon_ipsum():
    url = "https://baconipsum.com/api/?type=meat-and-filler"
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    return response.json()

def publish_message(data):
    message = json.dumps({"content": data}).encode("utf-8")
    future = publisher.publish(topic_path, message)
    print(f"📤 Publicado: {data}")
    print(f"🆔 Message ID: {future.result()}")

if __name__ == "__main__":
    bacon_texts = fetch_bacon_ipsum()
    publish_message(bacon_texts)