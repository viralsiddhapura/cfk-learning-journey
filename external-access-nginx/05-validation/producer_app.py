#!/usr/bin/env python3
"""Continuously produce sample orders through the NGINX bootstrap route.

Usage:
    python producer_app.py [messages_per_second] [duration_seconds]
"""

from __future__ import annotations

import json
import random
import sys
import time
import uuid

from confluent_kafka import Producer


BOOTSTRAP = "127.0.0.1:9092"
TOPIC = "orders"


def positive_int(value: str, name: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise SystemExit(f"{name} must be an integer, got {value!r}") from exc
    if parsed <= 0:
        raise SystemExit(f"{name} must be greater than zero")
    return parsed


def main() -> int:
    rate = positive_int(sys.argv[1], "messages_per_second") if len(sys.argv) > 1 else 20
    duration = positive_int(sys.argv[2], "duration_seconds") if len(sys.argv) > 2 else 30
    if len(sys.argv) > 3:
        raise SystemExit("usage: producer_app.py [messages_per_second] [duration_seconds]")

    run_id = uuid.uuid4().hex[:12]
    result = {"delivered": 0, "failed": 0}

    def delivery_report(error, message) -> None:
        if error is not None:
            result["failed"] += 1
            print(
                f"delivery failed for partition {message.partition()}: {error}",
                file=sys.stderr,
            )
        else:
            result["delivered"] += 1

    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "client.id": f"nginx-orders-{run_id}",
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 20,
            "batch.size": 262144,
            "socket.keepalive.enable": True,
            # The retired controller defaults to 600s; this lab raises its
            # stream timeout to 3600s. Refreshing at 480s remains safe if that
            # controller override is later removed.
            "connections.max.idle.ms": 480000,
            "socket.timeout.ms": 60000,
            "message.timeout.ms": 120000,
            "retry.backoff.ms": 100,
            "topic.metadata.refresh.interval.ms": 30000,
        }
    )

    print(
        f"producing about {rate} msg/s for {duration}s to {TOPIC!r} "
        f"through {BOOTSTRAP} (run_id={run_id})"
    )

    start = time.monotonic()
    sequence = 0
    interrupted = False
    try:
        while time.monotonic() - start < duration:
            second_started = time.monotonic()
            for _ in range(rate):
                sequence += 1
                key = f"customer-{sequence % 100}"
                value = json.dumps(
                    {
                        "run_id": run_id,
                        "order_id": sequence,
                        "customer_id": key,
                        "amount": round(random.uniform(5, 500), 2),
                        "created_at": time.time(),
                    },
                    separators=(",", ":"),
                ).encode("utf-8")

                while True:
                    try:
                        producer.produce(
                            TOPIC,
                            key=key.encode("utf-8"),
                            value=value,
                            on_delivery=delivery_report,
                        )
                        break
                    except BufferError:
                        producer.poll(0.1)
                producer.poll(0)

            remaining = 1.0 - (time.monotonic() - second_started)
            if remaining > 0:
                time.sleep(remaining)
    except KeyboardInterrupt:
        interrupted = True
        print("\nstopping producer and flushing queued records ...")

    outstanding = producer.flush(60)
    if outstanding:
        result["failed"] += outstanding
        print(f"{outstanding} records remained queued after flush", file=sys.stderr)

    print(
        f"delivered={result['delivered']} failed={result['failed']} "
        f"attempted={sequence}"
    )
    if interrupted:
        return 130
    return 1 if result["failed"] or result["delivered"] != sequence else 0


if __name__ == "__main__":
    raise SystemExit(main())
