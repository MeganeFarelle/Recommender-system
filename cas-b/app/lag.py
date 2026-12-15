"""Mesure les offsets validés d'un groupe sans rejoindre ce groupe."""
import json
import os
import sys


def main():
    from confluent_kafka import Consumer, TopicPartition
    from .events import TOPICS
    group = sys.argv[1] if len(sys.argv) > 1 else "casb-indexeur"
    consumer = Consumer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"), "group.id": group,
                         "enable.auto.commit": False, "enable.auto.offset.store": False})
    try:
        partitions = [TopicPartition(topic, p) for topic in TOPICS.values() for p in range(3)]
        committed = consumer.committed(partitions, timeout=10)
        result = []
        for part in committed:
            _, high = consumer.get_watermark_offsets(part, timeout=10)
            result.append({"topic": part.topic, "partition": part.partition, "offset": part.offset,
                           "fin": high, "lag": high - max(part.offset, 0), "valide": part.offset >= 0 or high == 0})
        print(json.dumps({"groupe": group, "lag": sum(p["lag"] for p in result),
                          "complet": all(p["valide"] for p in result), "partitions": result}))
    finally: consumer.close()


if __name__ == "__main__": main()
