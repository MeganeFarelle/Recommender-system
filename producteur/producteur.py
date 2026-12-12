"""INF116 · Producteur de télémétrie Vélia.

Simule une flotte de vélos et trottinettes connectés dans 3 métropoles
et publie un événement JSON par mesure dans le topic Kafka `telemetrie`.

À compléter : TODO 1 (la clé du message).
"""
import json
import math
import os
import random
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("TOPIC", "telemetrie")
NB_VEHICULES = int(os.getenv("NB_VEHICULES", "300"))
EVENEMENTS_PAR_SECONDE = float(os.getenv("EVENEMENTS_PAR_SECONDE", "50"))
TAUX_RETARD = float(os.getenv("TAUX_RETARD", "0.02"))

# Trois métropoles, quelques stations chacune (lat, lon)
STATIONS = {
    "lyon": {
        "LYO-PARTDIEU": (45.7606, 4.8590), "LYO-BELLECOUR": (45.7578, 4.8320),
        "LYO-TERREAUX": (45.7675, 4.8336), "LYO-CONFLUENCE": (45.7432, 4.8180),
    },
    "lille": {
        "LIL-FLANDRES": (50.6365, 3.0708), "LIL-REPUBLIQUE": (50.6302, 3.0606),
        "LIL-VIEUXLILLE": (50.6400, 3.0630),
    },
    "nantes": {
        "NAN-COMMERCE": (47.2130, -1.5590), "NAN-GARE": (47.2173, -1.5420),
        "NAN-ILE": (47.2066, -1.5640),
    },
}


class Vehicule:
    def __init__(self, numero: int):
        self.id = f"v-{numero:05d}"
        self.type = random.choice(["velo", "trottinette"])
        self.ville = random.choice(list(STATIONS))
        self.station = random.choice(list(STATIONS[self.ville]))
        self.lat, self.lon = STATIONS[self.ville][self.station]
        self.batterie = random.uniform(30, 100)
        self.en_trajet = False
        self.cap = random.uniform(0, 2 * math.pi)

    def avancer(self) -> None:
        """Fait évoluer l'état du véhicule d'un pas de simulation."""
        if self.en_trajet:
            pas = 0.0004
            self.cap += random.uniform(-0.4, 0.4)
            self.lat += pas * math.cos(self.cap)
            self.lon += pas * math.sin(self.cap)
            self.batterie = max(0.0, self.batterie - random.uniform(0.05, 0.3))
            if random.random() < 0.03:          # fin de trajet : dépôt à une station
                self.en_trajet = False
                self.station = random.choice(list(STATIONS[self.ville]))
                self.lat, self.lon = STATIONS[self.ville][self.station]
        else:
            self.batterie = min(100.0, self.batterie + random.uniform(0, 0.05))
            if random.random() < 0.02 and self.batterie > 15:   # début de trajet
                self.en_trajet = True
                self.station = None

    def evenement(self) -> dict:
        maintenant = datetime.now(timezone.utc)
        return {
            "vehicule_id": self.id,
            "type": self.type,
            "ville": self.ville,
            "station_id": self.station,
            "horodatage": maintenant.isoformat(timespec="milliseconds"),
            "position": {"lat": round(self.lat, 6), "lon": round(self.lon, 6)},
            "batterie": round(self.batterie, 1),
            "vitesse_kmh": round(random.uniform(8, 22), 1) if self.en_trajet else 0.0,
            "etat": "en_trajet" if self.en_trajet else "a_l_arret",
            "cadenas": "ouvert" if self.en_trajet else "ferme",
        }


def rapport(err, msg) -> None:
    if err is not None:
        print(f"Échec d'envoi : {err}", flush=True)


def main() -> None:
    producteur = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 50, "acks": "all"})
    flotte = [Vehicule(i) for i in range(1, NB_VEHICULES + 1)]
    retardes: list[tuple[float, dict]] = []   # (heure d'envoi prévue, événement)
    intervalle = 1.0 / EVENEMENTS_PAR_SECONDE
    envoyes = 0
    print(f"Producteur Vélia : {NB_VEHICULES} véhicules, {EVENEMENTS_PAR_SECONDE} évt/s vers {TOPIC}", flush=True)

    while True:
        v = random.choice(flotte)
        v.avancer()
        evt = v.evenement()

        if random.random() < TAUX_RETARD:
            # L'événement est mesuré maintenant mais arrivera 30 s à 3 min plus tard
            retardes.append((time.time() + random.uniform(30, 180), evt))
        else:
            # TODO 1 : choisir la clé du message (key=...).
            # Objectif : tous les événements d'un même véhicule dans la même partition,
            # pour garder leur ordre. Sans clé, Kafka répartit les messages au hasard.
            producteur.produce(TOPIC, key=None, value=json.dumps(evt), callback=rapport)
            envoyes += 1

        # Envoie les retardataires dont l'heure est venue
        a_envoyer = [e for t, e in retardes if t <= time.time()]
        retardes = [(t, e) for t, e in retardes if t > time.time()]
        for e in a_envoyer:
            producteur.produce(TOPIC, key=None, value=json.dumps(e), callback=rapport)  # TODO 1 (même clé)
            envoyes += 1

        producteur.poll(0)
        if envoyes and envoyes % 500 == 0:
            print(f"{envoyes} événements envoyés", flush=True)
        time.sleep(intervalle)


if __name__ == "__main__":
    main()
