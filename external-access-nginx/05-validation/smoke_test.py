#!/usr/bin/env python3
"""End-to-end proof of the external Kafka path through ingress-nginx.

Run this script on the host, not in Kubernetes. It checks the bootstrap TCP
route, every broker-specific TCP route, the advertised listener contract, and
produce/consume traffic deliberately sent to every topic partition.
"""

from __future__ import annotations

import json
import sys
import time
import uuid
from collections import defaultdict
from typing import NoReturn

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient


BOOTSTRAP = "127.0.0.1:9092"
EXPECTED_BROKER_ENDPOINTS = {
    ("127.0.0.1", 9093),
    ("127.0.0.1", 9094),
    ("127.0.0.1", 9095),
}
TOPIC = "orders"
EXPECTED_PARTITIONS = 6
MESSAGES_PER_PARTITION = 5
METADATA_TIMEOUT_SECONDS = 60
CONSUME_TIMEOUT_SECONDS = 45


def heading(title: str) -> None:
    print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")


def fail(message: str) -> NoReturn:
    raise SystemExit(f"FAIL: {message}")


def wait_for_healthy_metadata(admin: AdminClient):
    """Wait until the topic has six fully replicated, elected partitions."""
    deadline = time.monotonic() + METADATA_TIMEOUT_SECONDS
    last_problem = "metadata was not returned"

    while time.monotonic() < deadline:
        try:
            metadata = admin.list_topics(topic=TOPIC, timeout=10)
            topic = metadata.topics.get(TOPIC)
            broker_ids = set(metadata.brokers)
            if len(broker_ids) != 3:
                last_problem = f"expected 3 brokers, metadata returned {len(broker_ids)}"
            elif topic is None:
                last_problem = f"topic {TOPIC!r} does not exist"
            elif topic.error is not None:
                last_problem = f"topic metadata error: {topic.error}"
            elif len(topic.partitions) != EXPECTED_PARTITIONS:
                last_problem = (
                    f"expected {EXPECTED_PARTITIONS} partitions, found "
                    f"{len(topic.partitions)}"
                )
            else:
                unhealthy = [
                    partition.id
                    for partition in topic.partitions.values()
                    if partition.leader < 0
                    or partition.leader not in broker_ids
                    or len(partition.replicas) != 3
                    or len(partition.isrs) != 3
                    or not set(partition.replicas).issubset(broker_ids)
                    or not set(partition.isrs).issubset(broker_ids)
                ]
                if not unhealthy:
                    return metadata, topic
                last_problem = (
                    "partitions do not yet have a leader and three in-sync "
                    f"replicas: {sorted(unhealthy)}"
                )
        except KafkaException as exc:
            last_problem = str(exc)

        time.sleep(2)

    fail(f"Kafka did not become ready within {METADATA_TIMEOUT_SECONDS}s: {last_problem}")


def validate_broker_routes(metadata) -> dict[int, object]:
    """Check advertised endpoints and prove each NGINX port reaches its broker."""
    brokers = metadata.brokers
    if len(brokers) != 3:
        fail(f"expected exactly 3 brokers, metadata returned {len(brokers)}")

    actual_endpoints = {(broker.host, broker.port) for broker in brokers.values()}
    if actual_endpoints != EXPECTED_BROKER_ENDPOINTS:
        fail(
            "advertised broker endpoints differ from the NGINX port map; "
            f"expected={sorted(EXPECTED_BROKER_ENDPOINTS)}, "
            f"actual={sorted(actual_endpoints)}"
        )

    broker_by_port = {broker.port: broker for broker in brokers.values()}
    print("advertised brokers:")
    for broker in sorted(brokers.values(), key=lambda item: item.port):
        print(f"  broker {broker.id}: {broker.host}:{broker.port}")

    print("\nprobing each broker-specific NGINX TCP route:")
    for port in sorted(broker_by_port):
        expected_broker = broker_by_port[port]
        endpoint = f"127.0.0.1:{port}"
        direct_metadata = AdminClient(
            {
                "bootstrap.servers": endpoint,
                "client.id": f"nginx-route-probe-{port}",
                "socket.timeout.ms": 10000,
            }
        ).list_topics(timeout=15)

        origin_id = direct_metadata.orig_broker_id
        if origin_id != expected_broker.id:
            fail(
                f"{endpoint} should route to broker {expected_broker.id}, "
                f"but broker {origin_id} answered the metadata request"
            )
        print(f"  {endpoint} -> broker {origin_id}  OK")

    return brokers


def validate_leader_coverage(topic, broker_ids: set[int]) -> list[int]:
    """Require every broker to lead a partition before the traffic test."""
    partitions_by_leader: dict[int, list[int]] = defaultdict(list)
    for partition in topic.partitions.values():
        partitions_by_leader[partition.leader].append(partition.id)

    print("partition leaders:")
    for broker_id in sorted(broker_ids):
        partitions = sorted(partitions_by_leader.get(broker_id, []))
        print(f"  broker {broker_id}: {partitions}")

    missing = broker_ids - set(partitions_by_leader)
    if missing:
        fail(
            "cannot prove every broker route with partition traffic because "
            f"these brokers lead no {TOPIC!r} partitions: {sorted(missing)}"
        )

    return sorted(topic.partitions)


def produce_to_every_partition(partition_ids: list[int], run_id: str):
    expected_keys = {
        f"{run_id}:p{partition_id}:m{sequence}"
        for partition_id in partition_ids
        for sequence in range(MESSAGES_PER_PARTITION)
    }
    delivered: dict[str, tuple[int, int]] = {}
    errors: list[str] = []

    def delivery_report(error, message) -> None:
        key = message.key().decode("utf-8") if message.key() else "<missing-key>"
        if error is not None:
            errors.append(f"{key}: {error}")
            return
        delivered[key] = (message.partition(), message.offset())

    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "client.id": f"nginx-smoke-producer-{run_id}",
            "acks": "all",
            "enable.idempotence": True,
            "socket.keepalive.enable": True,
            "message.timeout.ms": 30000,
        }
    )

    for partition_id in partition_ids:
        for sequence in range(MESSAGES_PER_PARTITION):
            key = f"{run_id}:p{partition_id}:m{sequence}"
            value = json.dumps(
                {
                    "run_id": run_id,
                    "partition": partition_id,
                    "sequence": sequence,
                    "timestamp": time.time(),
                },
                separators=(",", ":"),
            ).encode("utf-8")
            producer.produce(
                TOPIC,
                partition=partition_id,
                key=key.encode("utf-8"),
                value=value,
                on_delivery=delivery_report,
            )
            producer.poll(0)

    outstanding = producer.flush(30)
    if outstanding:
        fail(f"{outstanding} records were still queued after the produce timeout")
    if errors:
        fail("delivery errors: " + "; ".join(errors[:5]))
    if set(delivered) != expected_keys:
        missing = sorted(expected_keys - set(delivered))
        fail(f"not every record was acknowledged; missing={missing[:5]}")

    delivered_partitions = {partition for partition, _ in delivered.values()}
    if delivered_partitions != set(partition_ids):
        fail(
            "records were not delivered to every partition; "
            f"delivered={sorted(delivered_partitions)}"
        )

    print(
        f"delivered {len(delivered)}/{len(expected_keys)} records to "
        f"partitions {sorted(delivered_partitions)}"
    )
    return expected_keys, delivered


def consume_this_run(
    expected_keys: set[str], delivered: dict[str, tuple[int, int]], run_id: str
) -> None:
    """Consume from the first delivered offset in each partition."""
    first_offset_by_partition: dict[int, int] = {}
    for partition, offset in delivered.values():
        current = first_offset_by_partition.get(partition)
        if current is None or offset < current:
            first_offset_by_partition[partition] = offset

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "client.id": f"nginx-smoke-consumer-{run_id}",
            "group.id": f"nginx-smoke-{run_id}",
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
            "socket.keepalive.enable": True,
        }
    )
    consumer.assign(
        [
            TopicPartition(TOPIC, partition, offset)
            for partition, offset in sorted(first_offset_by_partition.items())
        ]
    )

    seen: set[str] = set()
    deadline = time.monotonic() + CONSUME_TIMEOUT_SECONDS
    try:
        while seen != expected_keys and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error() is not None:
                raise KafkaException(message.error())
            if message.key() is None:
                continue
            key = message.key().decode("utf-8")
            if key in expected_keys:
                seen.add(key)
    finally:
        consumer.close()

    if seen != expected_keys:
        missing = sorted(expected_keys - seen)
        fail(
            f"consumed {len(seen)}/{len(expected_keys)} records from this run; "
            f"missing={missing[:5]}"
        )
    print(f"consumed {len(seen)}/{len(expected_keys)} records from this run")


def main() -> int:
    run_id = uuid.uuid4().hex[:12]

    heading(f"1. Metadata through bootstrap route {BOOTSTRAP}")
    admin = AdminClient(
        {
            "bootstrap.servers": BOOTSTRAP,
            "client.id": f"nginx-smoke-admin-{run_id}",
            "socket.timeout.ms": 10000,
        }
    )
    metadata, topic = wait_for_healthy_metadata(admin)
    print(f"cluster id: {metadata.cluster_id}")
    print(f"controller: broker {metadata.controller_id}")

    heading("2. Advertised listeners and one-to-one NGINX broker routes")
    brokers = validate_broker_routes(metadata)

    heading("3. Partition leader coverage")
    partition_ids = validate_leader_coverage(topic, set(brokers))

    heading("4. Produce explicitly to every partition")
    expected_keys, delivered = produce_to_every_partition(partition_ids, run_id)

    heading("5. Consume exactly the records produced by this run")
    consume_this_run(expected_keys, delivered, run_id)

    heading("ALL CHECKS PASSED")
    print(
        "bootstrap, all three broker routes, advertised listeners, "
        "partition writes, and reads are healthy"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("\nInterrupted", file=sys.stderr)
        raise SystemExit(130)
