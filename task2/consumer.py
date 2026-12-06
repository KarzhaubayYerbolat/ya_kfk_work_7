from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "nifi-out-reader",
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["nifi-out"])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"ERROR: {msg.error()}")
            continue
        print(f"Received from {msg.topic()}[{msg.partition()}] offset={msg.offset()}: {msg.value().decode()}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
