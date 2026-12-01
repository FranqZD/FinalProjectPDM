import gzip
import json
import time
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "amazon-reviews"
INPUT_FILE = "part-0242.json.gz"
DELAY_SECONDS = 0.2      # pausa entre mensajes (simula tiempo real)
MAX_MESSAGES = 5000      # cuántas reseñas mandar

# 1. Crear el tópico si no existe
admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
try:
    for t, f in admin.create_topics([NewTopic(TOPIC, num_partitions=3)]).items():
        f.result()
        print(f"Tópico '{t}' creado")
except Exception as e:
    print(f"(el tópico ya existe: {e})")

producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

# 2. Leer reseñas del archivo de la Parte I y mandarlas una por una
sent = 0
with gzip.open(INPUT_FILE, "rt", encoding="utf-8") as f:
    for line in f:
        review = json.loads(line)
        producer.produce(topic=TOPIC, key=review.get("asin"), value=json.dumps(review))
        producer.poll(0)
        sent += 1
        print(f"[{sent}] {review.get('reviewerID')} -> {review.get('asin')} ({review.get('overall')}★)")
        if sent >= MAX_MESSAGES:
            break
        time.sleep(DELAY_SECONDS)

producer.flush()
print(f"Listo: {sent} reseñas enviadas a '{TOPIC}'")