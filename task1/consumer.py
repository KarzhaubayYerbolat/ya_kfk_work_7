from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer

sr = SchemaRegistryClient({"url": "http://localhost:8081"})

consumer = DeserializingConsumer({
    "bootstrap.servers": "localhost:9092,localhost:9093,localhost:9094",
    "group.id": "users-group",
    "auto.offset.reset": "earliest",
    "key.deserializer": StringDeserializer(),
    "value.deserializer": AvroDeserializer(sr),
})
consumer.subscribe(["users"])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"ERROR: {msg.error()}")
            continue
        print(f"Received: key={msg.key()} partition={msg.partition()} offset={msg.offset()} value={msg.value()}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
