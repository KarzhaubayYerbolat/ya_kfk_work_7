from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

TOPIC = "users"
schema = open("schema/user.avsc").read()
sr = SchemaRegistryClient({"url": "http://localhost:8081"})

producer = SerializingProducer({
    "bootstrap.servers": "localhost:9092,localhost:9093,localhost:9094",
    "acks": "all",
    "key.serializer": StringSerializer(),
    "value.serializer": AvroSerializer(sr, schema),
})


def on_delivery(err, msg):
    if err:
        print(f"ERROR: {err}")
    else:
        print(f"Sent: key={msg.key()} partition={msg.partition()} offset={msg.offset()}")


for i in range(1, 11):
    user = {"id": i, "name": f"user-{i}", "email": f"user{i}@example.com"}
    producer.produce(TOPIC, key=str(i), value=user, on_delivery=on_delivery)

producer.flush()
