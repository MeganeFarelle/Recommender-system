"""INF116 · Indexeur Kafka -> Elasticsearch.

Lit le topic `telemetrie` dans un groupe de consommateurs et écrit les
événements dans l'index Elasticsearch `velia-telemetrie`, par lots.

À compléter : TODO 2 (mapping), TODO 3 (identifiant), TODO 4 (validation des offsets).
"""
import json
import os
import time

from confluent_kafka import Consumer, KafkaException
from elasticsearch import Elasticsearch, helpers

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("TOPIC", "telemetrie")
GROUPE = os.getenv("GROUPE", "velia-indexeur")
ES_URL = os.getenv("ES_URL", "http://localhost:9200")
INDEX = os.getenv("INDEX", "velia-telemetrie")
TAILLE_LOT = int(os.getenv("TAILLE_LOT", "200"))
DELAI_LOT_S = float(os.getenv("DELAI_LOT_S", "2"))

MAPPING = {
    "properties": {
        "vehicule_id": {"type": "keyword"},
        "type": {"type": "keyword"},
        "ville": {"type": "keyword"},
        "station_id": {"type": "keyword"},
        # TODO 2 : typer ces trois champs pour pouvoir filtrer par date
        # et afficher les positions sur une carte Kibana.
        # Types Elasticsearch utiles : keyword, float, date, geo_point
        "horodatage": {"type": "TODO"},          # temps de l'événement
        "ingere_le": {"type": "TODO"},           # temps de traitement
        "position": {"type": "TODO"},
        "batterie": {"type": "float"},
        "vitesse_kmh": {"type": "float"},
        "etat": {"type": "keyword"},
        "cadenas": {"type": "keyword"},
        "retard_s": {"type": "float"},
    }
}


def preparer_index(es: Elasticsearch) -> None:
    if not es.indices.exists(index=INDEX):
        es.indices.create(index=INDEX, mappings=MAPPING,
                          settings={"number_of_shards": 1, "number_of_replicas": 0})
        print(f"Index {INDEX} créé", flush=True)


def vers_action(evt: dict, ingere_le: float) -> dict:
    from datetime import datetime, timezone
    t_evt = datetime.fromisoformat(evt["horodatage"])
    t_ing = datetime.fromtimestamp(ingere_le, tz=timezone.utc)
    evt["ingere_le"] = t_ing.isoformat(timespec="milliseconds")
    evt["retard_s"] = round((t_ing - t_evt).total_seconds(), 1)
    return {
        "_index": INDEX,
        # TODO 3 : donner un identifiant "_id" stable au document, construit à partir
        # de l'événement, pour qu'un message relu n'écrive pas un doublon.
        "_source": evt,
    }


def main() -> None:
    es = Elasticsearch(ES_URL)
    preparer_index(es)

    consommateur = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUPE,
        "auto.offset.reset": "earliest",   # un nouveau groupe relit tout l'historique
        "enable.auto.commit": False,        # on valide nous-mêmes, après écriture
    })
    consommateur.subscribe([TOPIC])
    print(f"Indexeur : {TOPIC} -> {INDEX} (groupe {GROUPE})", flush=True)

    lot, debut_lot, total = [], time.time(), 0
    try:
        while True:
            msg = consommateur.poll(0.5)
            if msg is not None:
                if msg.error():
                    raise KafkaException(msg.error())
                lot.append(vers_action(json.loads(msg.value()), time.time()))

            if lot and (len(lot) >= TAILLE_LOT or time.time() - debut_lot >= DELAI_LOT_S):
                # TODO 4 : la validation des offsets est faite AVANT l'écriture.
                # Que se passe-t-il si l'indexeur plante entre les deux lignes ?
                # Déplacez-la pour obtenir la garantie « au moins une fois ».
                consommateur.commit(asynchronous=False)
                helpers.bulk(es, lot)
                total += len(lot)
                print(f"{total} documents indexés", flush=True)
                lot, debut_lot = [], time.time()
    finally:
        consommateur.close()


if __name__ == "__main__":
    main()
