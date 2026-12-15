"""creation des topics et lecture des messages en temps reel."""

import argparse
import json
import time

from .common import BROKER, producer, send

SUFFIXES = ["stream", "transformed", "aggregates", "history_raw", "records", "anomalies", "invalid"]


def init_topics(prefix="weather"):
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    # un seul broker implique un facteur de replication egal a un pour ce tp
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    existing = set(admin.list_topics())
    for suffix in SUFFIXES:
        name = prefix + "_" + suffix
        if name not in existing:
            try:
                admin.create_topics([NewTopic(name, num_partitions=3, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
        print("Topic :", name)
    admin.close()


def consume(topic, maximum=0, idle_seconds=0):
    from kafka import KafkaConsumer

    # le topic est fourni en argument et la lecture continue tant que le programme tourne
    consumer = KafkaConsumer(topic, bootstrap_servers=BROKER, auto_offset_reset="earliest",
                             group_id=None, enable_auto_commit=False)
    count = 0
    last = time.monotonic()
    try:
        while not maximum or count < maximum:
            batches = consumer.poll(timeout_ms=1000, max_records=100)
            for messages in batches.values():
                for message in messages:
                    print(message.value.decode("utf-8"), flush=True)
                    last = time.monotonic()
                    count += 1
                    if maximum and count >= maximum:
                        return count
            if idle_seconds and time.monotonic() - last >= idle_seconds:
                break
    finally:
        consumer.close()
    return count


def snapshot(topic):
    from kafka import KafkaConsumer, TopicPartition

    # on lit jusquaux offsets de fin observes au debut pour obtenir une vue finie
    consumer = KafkaConsumer(bootstrap_servers=BROKER, enable_auto_commit=False, group_id=None)
    partitions = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or [])]
    consumer.assign(partitions)
    consumer.seek_to_beginning(*partitions)
    ends = consumer.end_offsets(partitions)
    records = []
    deadline = time.monotonic() + 180
    try:
        while any(consumer.position(p) < ends[p] for p in partitions):
            for p, batch in consumer.poll(timeout_ms=1000, max_records=5000).items():
                records.extend(json.loads(m.value) for m in batch if m.offset < ends[p])
            if time.monotonic() > deadline:
                raise TimeoutError("Lecture Kafka trop longue : " + topic)
    finally:
        consumer.close()
    return records


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="action", required=True)
    init = sub.add_parser("init")
    init.add_argument("--prefix", default="weather")
    hello = sub.add_parser("hello")
    hello.add_argument("--topic", default="weather_stream")
    reader = sub.add_parser("consume")
    reader.add_argument("topic")
    reader.add_argument("--max-messages", type=int, default=0)
    reader.add_argument("--idle-seconds", type=int, default=0)
    args = parser.parse_args()
    if args.action == "init":
        init_topics(args.prefix)
    elif args.action == "hello":
        client = producer()
        send(client, args.topic, {"msg": "Hello Kafka"}).get(timeout=30)
        client.close()
        print("Message envoye : Hello Kafka")
    else:
        consume(args.topic, args.max_messages, args.idle_seconds)


if __name__ == "__main__":
    main()
