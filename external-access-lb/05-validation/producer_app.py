#!/usr/bin/env python3
"""
The "producer application" from the scenario, running OUTSIDE the cluster and
reaching the brokers through the LoadBalancers.

    python producer_app.py [messages_per_second] [duration_seconds]

The settings below are the ones that actually matter when a load balancer sits
between the producer and the brokers - each is explained inline.
"""
import sys, json, time, random
from confluent_kafka import Producer

RATE = int(sys.argv[1]) if len(sys.argv) > 1 else 20
SECS = int(sys.argv[2]) if len(sys.argv) > 2 else 30
TOPIC = "orders"

conf = {
    # Only the BOOTSTRAP LB goes here. Everything after the first metadata
    # response is driven by advertised.listeners (127.0.0.1:9093/9094/9095).
    "bootstrap.servers": "127.0.0.1:9092",

    "acks": "all",                     # all in-sync replicas must ack
    "enable.idempotence": True,        # no duplicates on retry
    "compression.type": "lz4",
    "linger.ms": 20,                   # batch harder - fewer, bigger round trips
    "batch.size": 262144,

    # --- the load-balancer-specific ones -------------------------------------
    # An idle LB silently drops long-lived TCP connections (AWS NLB: 350s,
    # Azure: 4min). Recycle connections before the LB does it for us, otherwise
    # the first produce after an idle gap dies with a broken pipe.
    "connections.max.idle.ms": 240000,

    # Keep the socket warm so an idle-timeout LB never sees a quiet connection.
    "socket.keepalive.enable": True,

    # A hop through an LB adds latency and can black-hole a request; give the
    # client room to retry rather than failing the batch.
    "socket.timeout.ms": 60000,
    "message.timeout.ms": 120000,
    "retries": 2147483647,
    "retry.backoff.ms": 100,

    # When a broker moves (pod reschedule behind the same LB port), refresh the
    # cluster picture quickly instead of hammering a stale leader.
    "topic.metadata.refresh.interval.ms": 30000,
}

sent = {"ok": 0, "err": 0}
def cb(err, msg):
    if err:
        sent["err"] += 1
        print(f"  DELIVERY FAILED p={msg.partition() if msg else '?'}: {err}")
    else:
        sent["ok"] += 1

p = Producer(conf)
print(f"producing ~{RATE} msg/s for {SECS}s to '{TOPIC}' via 127.0.0.1:9092 ...")
start, i = time.time(), 0
while time.time() - start < SECS:
    for _ in range(RATE):
        i += 1
        p.produce(TOPIC,
                  key=f"cust-{i % 100}".encode(),
                  value=json.dumps({
                      "order_id": i,
                      "customer": f"cust-{i % 100}",
                      "amount": round(random.uniform(5, 500), 2),
                      "ts": time.time(),
                  }).encode(),
                  callback=cb)
    p.poll(0)
    time.sleep(1)
p.flush(60)

print(f"\ndelivered={sent['ok']}  failed={sent['err']}")
sys.exit(1 if sent["err"] else 0)
