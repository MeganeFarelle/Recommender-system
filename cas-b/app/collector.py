"""Collecte HTTP paginée. Le curseur avance seulement après confirmation Kafka."""
import argparse
import json
import os
from pathlib import Path
import sqlite3
import time
from urllib.parse import urlencode
from urllib.request import urlopen

from .events import routing, validate


def get_json(url):
    with urlopen(url, timeout=15) as response:
        return json.load(response)


class Checkpoint:
    def __init__(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.execute("CREATE TABLE IF NOT EXISTS checkpoints(cursor INTEGER NOT NULL, recorded_at TEXT DEFAULT CURRENT_TIMESTAMP)")
        self.db.commit()

    def read(self):
        row = self.db.execute("SELECT cursor FROM checkpoints ORDER BY rowid DESC LIMIT 1").fetchone()
        return row[0] if row else 0

    def save(self, cursor):
        self.db.execute("INSERT INTO checkpoints(cursor) VALUES(?)", (cursor,))
        self.db.commit()


def publish_page(producer, events):
    errors = []
    def delivered(err, message):
        if err is not None: errors.append(str(err))
    # Valider toute la page avant la première publication.
    checked = [validate(event) for event in events]
    for event in checked:
        topic, key = routing(event)
        while True:
            try:
                # Kafka utilise l'heure d'ingestion pour la rétention. L'heure métier
                # ancienne reste dans le JSON, y compris lors du rejeu annuel.
                producer.produce(topic, key=key, value=json.dumps(event), callback=delivered)
                break
            except BufferError:
                producer.poll(.5)
        producer.poll(0)
    pending = producer.flush(30)
    if errors or pending:
        raise RuntimeError(f"Page Kafka non confirmée : {len(errors)} erreurs, {pending} en attente")
    return len(checked)


def collect(producer, source, after, *, once=False, since=None, until=None, checkpoint=None):
    total = 0
    while True:
        query = {"after": after, "limit": 200}
        if since: query["since"] = since
        if until: query["until"] = until
        data = get_json(source.rstrip("/") + "/events?" + urlencode(query))
        events = data["events"]
        total += publish_page(producer, events)
        cursor = int(data["next_cursor"])
        if cursor < after or (events and cursor <= after):
            raise ValueError("L'API n'a pas fait progresser son curseur")
        # Le fichier de suivi n'avance qu'après les confirmations de livraison.
        if checkpoint and cursor != after: checkpoint.save(cursor)
        after = cursor
        if events: print(f"Collecte : {len(events)} événements confirmés, curseur={after}, total={total}", flush=True)
        if once and not data["has_more"]: return total
        if not data["has_more"]: time.sleep(2)


def main():
    from confluent_kafka import Producer
    parser = argparse.ArgumentParser()
    parser.add_argument("--replay", action="store_true", help="Relire sans modifier le curseur du collecteur continu")
    parser.add_argument("--once", action="store_true", help="Rattraper les pages disponibles puis terminer")
    parser.add_argument("--since"); parser.add_argument("--until")
    args = parser.parse_args()
    if args.replay and not args.until:
        from datetime import datetime, timezone
        args.until = datetime.now(timezone.utc).isoformat()
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                         "acks": "all", "enable.idempotence": True, "linger.ms": 25})
    checkpoint = None if args.replay else Checkpoint(os.getenv("CHECKPOINT_DB", "/data/collector.sqlite"))
    after = checkpoint.read() if checkpoint else 0
    while True:
        try:
            collect(producer, os.getenv("SOURCE_API_URL", "http://source-api:8000"), after,
                    once=args.once or args.replay, since=args.since, until=args.until, checkpoint=checkpoint)
            return
        except Exception as exc:
            print(f"Collecte interrompue sans avancer le curseur : {type(exc).__name__}: {exc}", flush=True)
            if args.once or args.replay: raise
            time.sleep(3)
            after = checkpoint.read()


if __name__ == "__main__": main()
