import json
import time
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092", "acks": "all"})


def on_delivery(err, msg):
    print(f"ERROR: {err}" if err else f"Sent to {msg.topic()}[{msg.partition()}] offset={msg.offset()}: {msg.value().decode()}")


for i in range(1, 11):
    event = {"id": i, "event": "order_created", "amount": i * 100, "ts": int(time.time())}
    producer.produce("nifi-in", key=str(i), value=json.dumps(event), on_delivery=on_delivery)

producer.flush()
