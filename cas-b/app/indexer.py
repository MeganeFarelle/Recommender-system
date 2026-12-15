"""Écriture au moins une fois avec documents immuables et offsets explicites."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time

from .events import MAPPING, TOPICS, action, classify_bulk_errors


def write_then_commit(es, consumer, messages, index, bulk, partition_type, crash_marker=None):
    actions = [action(json.loads(message.value()), index) for message in messages]
    written, errors = bulk(es, actions, raise_on_error=False)
    duplicates = classify_bulk_errors(errors)
    # Injection de panne pour vérifier le cas écriture réussie / offset non validé.
    if crash_marker and not Path(crash_marker).exists():
        Path(crash_marker).parent.mkdir(parents=True, exist_ok=True)
        Path(crash_marker).touch(exist_ok=False)
        raise RuntimeError("Panne de démonstration après écriture et avant commit")
    offsets = {}
    for msg in messages:
        key = (msg.topic(), msg.partition())
        offsets[key] = max(offsets.get(key, 0), msg.offset() + 1)
    consumer.commit(offsets=[partition_type(topic, partition, offset) for (topic, partition), offset in offsets.items()], asynchronous=False)
    return written, duplicates


def main():
    from confluent_kafka import Consumer, KafkaException, TopicPartition
    from elasticsearch import Elasticsearch, helpers
    es = Elasticsearch(os.getenv("ES_URL", "http://elasticsearch:9200"), request_timeout=30)
    index = os.getenv("INDEX", "casb-evenements")
    if not es.indices.exists(index=index):
        es.indices.create(index=index, mappings=MAPPING, settings={"number_of_shards": 1, "number_of_replicas": 0})
    group = os.getenv("GROUPE", "casb-indexeur")
    consumer = Consumer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                         "group.id": group, "auto.offset.reset": "earliest",
                         "enable.auto.commit": False, "enable.auto.offset.store": False})
    consumer.subscribe(list(TOPICS.values()))
    batch = []; started = time.monotonic()
    print(f"Indexeur : groupe={group}, index={index}, 3 topics", flush=True)
    try:
        while True:
            msg = consumer.poll(.5)
            if msg is not None:
                if msg.error(): raise KafkaException(msg.error())
                batch.append(msg)
            if batch and (len(batch) >= 200 or time.monotonic() - started >= 2):
                inserted, duplicates = write_then_commit(es, consumer, batch, index, helpers.bulk, TopicPartition,
                                                        os.getenv("CRASH_AFTER_WRITE_MARKER"))
                print(json.dumps({"date": datetime.now(timezone.utc).isoformat(), "lot": len(batch),
                                  "crees": inserted, "deja_presents": duplicates, "offsets_valides": True}), flush=True)
                batch = []; started = time.monotonic()
    finally:
        consumer.close()


if __name__ == "__main__": main()
