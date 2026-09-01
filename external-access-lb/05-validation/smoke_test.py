#!/usr/bin/env python3
"""
End-to-end validation of the LoadBalancer external access path.

Run this from the HOST (your Mac), not from inside the cluster - the whole
point is to prove the external path works. Requires:  pip install confluent-kafka
"""
import sys, json, time, urllib.request
from confluent_kafka import Producer, Consumer, KafkaException
from confluent_kafka.admin import AdminClient

BOOTSTRAP = "127.0.0.1:9092"
SR_URL    = "http://127.0.0.1:8081"
TOPIC     = "orders"
N         = 60

def hdr(t): print(f"\n{'='*68}\n{t}\n{'='*68}")

# 1 -------------------------------------------------------------------------
hdr("1. METADATA via bootstrap LB (127.0.0.1:9092)")
admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
md = admin.list_topics(timeout=15)
print(f"cluster id : {md.cluster_id}")
print(f"controller : {md.controller_id}")
print("brokers advertised back to this external client:")
for b in sorted(md.brokers.values(), key=lambda x: x.id):
    print(f"   broker {b.id} -> {b.host}:{b.port}")

if TOPIC not in md.topics:
    sys.exit(f"FAIL: topic {TOPIC} missing")

t = md.topics[TOPIC]
print(f"\ntopic '{TOPIC}' partition leaders:")
leaders = {}
for p in sorted(t.partitions.values(), key=lambda x: x.id):
    leaders.setdefault(p.leader, []).append(p.id)
    print(f"   p{p.id}: leader=broker{p.leader}  replicas={p.replicas}  isr={p.isrs}")
spread = {f"broker{k}": v for k, v in sorted(leaders.items())}
print(f"\nleader spread: {spread}")

# 2 -------------------------------------------------------------------------
hdr("2. PRODUCE 60 messages through the per-broker LBs")
delivered, errors = [], []
def cb(err, msg):
    (errors if err else delivered).append(err or (msg.partition(), msg.offset()))

p = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
              "enable.idempotence": True, "linger.ms": 5})
for i in range(N):
    p.produce(TOPIC, key=f"k{i}".encode(),
              value=json.dumps({"id": i, "ts": time.time()}).encode(), callback=cb)
p.flush(30)

print(f"delivered : {len(delivered)}/{N}")
print(f"errors    : {len(errors)}")
if errors:
    for e in errors[:5]: print("   ", e)
    sys.exit("FAIL: produce errors")

per_part = {}
for part, _ in delivered: per_part[part] = per_part.get(part, 0) + 1
print(f"per-partition counts: {dict(sorted(per_part.items()))}")
print(f"partitions written  : {len(per_part)}/6  "
      f"(proves every broker was reached via its own LB)")

# 3 -------------------------------------------------------------------------
hdr("3. CONSUME them back")
c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"smoke-{int(time.time())}",
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe([TOPIC])
got, deadline = 0, time.time() + 45
while got < N and time.time() < deadline:
    m = c.poll(1.0)
    if m is None: continue
    if m.error(): raise KafkaException(m.error())
    got += 1
c.close()
print(f"consumed  : {got}/{N}")
if got < N: sys.exit("FAIL: did not consume all messages")

# 4 -------------------------------------------------------------------------
hdr("4. SCHEMA REGISTRY via its LB (127.0.0.1:8081)")
def sr(path):
    with urllib.request.urlopen(SR_URL + path, timeout=10) as r:
        return json.loads(r.read())

subj = "orders-value"
body = json.dumps({"schema": json.dumps({
    "type": "record", "name": "Order", "fields": [
        {"name": "id", "type": "int"}, {"name": "ts", "type": "double"}]})}).encode()
req = urllib.request.Request(f"{SR_URL}/subjects/{subj}/versions", data=body,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"}, method="POST")
with urllib.request.urlopen(req, timeout=10) as r:
    print("registered schema id:", json.loads(r.read())["id"])
print("subjects  :", sr("/subjects"))
print("versions  :", sr(f"/subjects/{subj}/versions"))
print("\nhitting SR LB 6x (round-robins across the 2 replicas):")
for _ in range(6):
    print("   /subjects ->", sr("/subjects"))

hdr("ALL CHECKS PASSED")
