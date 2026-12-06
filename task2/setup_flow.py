"""Создаёт в NiFi поток: ConsumeKafka(nifi-in) -> PublishKafka(nifi-out) + PutFile(/output)."""
import json
import time
import urllib.request

API = "http://localhost:8080/nifi-api"
KAFKA = "kafka:29092"


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req) as r:
        return json.loads(r.read() or "{}")


def processor(pg, name, ptype, x, props, auto_terminate=()):
    body = {"revision": {"version": 0}, "component": {
        "name": name, "type": ptype, "position": {"x": x, "y": 0},
        "config": {"properties": props, "autoTerminatedRelationships": list(auto_terminate)},
    }}
    return call("POST", f"/process-groups/{pg}/processors", body)["id"]


def connect(pg, src, dst):
    body = {"revision": {"version": 0}, "component": {
        "source": {"id": src, "groupId": pg, "type": "PROCESSOR"},
        "destination": {"id": dst, "groupId": pg, "type": "PROCESSOR"},
        "selectedRelationships": ["success"],
    }}
    call("POST", f"/process-groups/{pg}/connections", body)


for _ in range(60):
    try:
        pg = call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
        break
    except Exception:
        print("waiting for NiFi...")
        time.sleep(5)
else:
    raise SystemExit("NiFi is not available")

kafka_pkg = "org.apache.nifi.processors.kafka.pubsub."
consume = processor(pg, "ConsumeKafka", kafka_pkg + "ConsumeKafka_2_6", 0, {
    "bootstrap.servers": KAFKA, "topic": "nifi-in",
    "group.id": "nifi", "auto.offset.reset": "earliest",
})
publish = processor(pg, "PublishKafka", kafka_pkg + "PublishKafka_2_6", 500, {
    "bootstrap.servers": KAFKA, "topic": "nifi-out", "use-transactions": "false",
}, ["success", "failure"])
putfile = processor(pg, "PutFile", "org.apache.nifi.processors.standard.PutFile", -500, {
    "Directory": "/opt/nifi/nifi-current/output",
}, ["success", "failure"])

connect(pg, consume, publish)
connect(pg, consume, putfile)
call("PUT", f"/flow/process-groups/{pg}", {"id": pg, "state": "RUNNING"})
print("Flow started: nifi-in -> NiFi -> nifi-out + ./output")
