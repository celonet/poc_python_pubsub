import json
from google.cloud import pubsub_v1
from google.api_core.exceptions import NotFound, AlreadyExists
from dotenv import load_dotenv
import os

load_dotenv()

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
TOPIC_ID = os.getenv("TOPIC_NAME")
SUBSCRIPTION_ID = os.getenv("PUBSUB_SUBSCRIPTION")

topic_path = f"projects/{PROJECT_ID}/topics/{TOPIC_ID}"
subscription_path = f"projects/{PROJECT_ID}/subscriptions/{SUBSCRIPTION_ID}"

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()

try:
    subscriber.get_subscription(request={"subscription": subscription_path})
    print(f"✔ Assinatura existe: {subscription_path}")
except NotFound:
    ack_deadline_seconds = 20
    retain_acked_messages = False
    flow_control = pubsub_v1.types.FlowControl(max_messages=10)

    subscriber.create_subscription(
        name=subscription_path,
        topic=topic_path,
        ack_deadline_seconds=ack_deadline_seconds,
    )
    print(f"🆕 Assinatura criada: {subscription_path}")
except AlreadyExists:
    print(f"✔ Assinatura já existia: {subscription_path}")

def callback(message: pubsub_v1.subscriber.message.Message):
    try:
        data = json.loads(message.data.decode("utf-8"))
        print("Mensagem:", data)
        message.ack()
    except Exception as e:
        print("Falha ao processar:", e)

flow_control = pubsub_v1.types.FlowControl(max_messages=10)
future = subscriber.subscribe(
    subscription_path,
    callback=callback,
    flow_control=flow_control,
)
print(f"📡 Ouvindo: {subscription_path}")

try:
    future.result()
except KeyboardInterrupt:
    print("Encerrando…")
    future.cancel()
    subscriber.close()
