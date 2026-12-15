"""consommateur kafka qui sauvegarde les documents json dans hdfs."""

import argparse
import json
import time
from collections import defaultdict

from .common import BROKER, HDFS_ROOT, city_path, read_hdfs_json, stable_id, write_hdfs_json


def target(record, topic, base):
    root = city_path(record["country"], record["city"], base)
    if topic.endswith("_history_raw"):
        return root + "/weather_history_raw/data.json"
    if topic.endswith("_records"):
        return root + "/weather_records/records.json"
    if topic.endswith("_anomalies"):
        # lannee et le mois sont ceux de la mesure et non de sa sauvegarde
        return root + "/anomalies/" + record["event_time"][:4] + "/" + record["event_time"][5:7] + "/anomalies.json"
    if topic.endswith("_aggregates"):
        return root + "/aggregates/aggregates.json"
    return root + "/alerts.json"


def persist(records, topic, base=HDFS_ROOT):
    groups = defaultdict(list)
    for record in records:
        if record.get("city") and record.get("country"):
            groups[target(record, topic, base)].append(record)
    total = 0
    for path, incoming in groups.items():
        # une relecture kafka remplace le meme identifiant au lieu de le compter deux fois
        # cela conserve aussi la version la plus recente dun agregat de fenetre
        previous = read_hdfs_json(path)
        documents = {r.get("event_id", stable_id(json.dumps(r, sort_keys=True))): r for r in previous}
        for record in incoming:
            documents[record.get("event_id", stable_id(json.dumps(record, sort_keys=True)))] = record
        write_hdfs_json(path, documents.values())
        print("Fichier HDFS :", path, len(documents), "documents", flush=True)
        total += len(incoming)
    return total


def consume_to_hdfs(topic, base=HDFS_ROOT, until_current=False, group=None):
    from kafka import KafkaConsumer, TopicPartition
    from kafka.structs import OffsetAndMetadata

    # les offsets ne sont valides quapres la sauvegarde de tous les fichiers
    consumer = KafkaConsumer(bootstrap_servers=BROKER, group_id=group or "hdfs-" + topic,
                             enable_auto_commit=False, auto_offset_reset="earliest")
    parts = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or [])]
    if not parts:
        raise ValueError("Topic absent : " + topic)
    consumer.assign(parts)
    for part in parts:
        consumer.seek(part, consumer.committed(part) or 0)
    ends = consumer.end_offsets(parts) if until_current else None
    records = []
    offsets = {}
    total = 0
    last_write = time.monotonic()
    try:
        while True:
            complete = ends is not None and all(consumer.position(p) >= ends[p] for p in parts)
            batches = {} if complete else consumer.poll(timeout_ms=1000, max_records=10000)
            for part, batch in batches.items():
                for message in batch:
                    if ends is not None and message.offset >= ends[part]:
                        continue
                    records.append(json.loads(message.value))
                    offsets[part] = message.offset + 1
            # une execution finie regroupe les messages pour limiter les petits fichiers et les reecritures
            flush = complete or (ends is None and records and time.monotonic() - last_write >= 5)
            if flush and records:
                total += persist(records, topic, base)
                consumer.commit({p: OffsetAndMetadata(offset, "", -1) for p, offset in offsets.items()})
                records.clear()
                offsets.clear()
                last_write = time.monotonic()
            if complete:
                return total
    except KeyboardInterrupt:
        if records:
            total += persist(records, topic, base)
            consumer.commit({p: OffsetAndMetadata(offset, "", -1) for p, offset in offsets.items()})
    finally:
        consumer.close()
    return total


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="weather_transformed")
    parser.add_argument("--base-path", default=HDFS_ROOT)
    parser.add_argument("--until-current", action="store_true")
    parser.add_argument("--group")
    args = parser.parse_args()
    print("Messages sauvegardes :", consume_to_hdfs(args.topic, args.base_path, args.until_current, args.group))


if __name__ == "__main__":
    main()
