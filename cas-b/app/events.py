"""Contrat commun : identités stables, clés Kafka et mapping Elasticsearch."""
from datetime import datetime, timezone
import math
import random
import uuid

TOPICS = {"visionnage": "visionnages", "chat": "activite-chat", "chaine": "etat-chaines"}
CATEGORIES = ["programmation", "musique", "jeux-video", "cuisine"]
CHANNELS = [
    {"chaine_id": f"c{i:02d}", "nom": ["Alice", "Nora", "Karim", "Ines"][i % 4] + f" {i}",
     "categorie": CATEGORIES[i % 4], "langue": "fr" if i % 5 else "en"}
    for i in range(1, 21)
]
MAPPING = {"dynamic": "strict", "properties": {
    **{key: {"type": "keyword"} for key in ["event_id", "type_evenement", "spectateur_id", "chaine_id", "categorie", "langue", "statut"]},
    **{key: {"type": "date"} for key in ["horodatage", "ingere_le"]},
    **{key: {"type": "float"} for key in ["duree_secondes", "retard_s"]},
    **{key: {"type": "integer"} for key in ["nb_messages", "nb_spectateurs"]},
}}


def iso(value):
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def parse_date(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("La date doit comporter son fuseau horaire")
    return parsed.astimezone(timezone.utc)


def make_event(sequence, when, dataset="demo"):
    """Données fictives reproductibles. L'identifiant est fixé à la création."""
    rng = random.Random(sequence)
    channel = rng.choice(CHANNELS)
    kind = ["visionnage", "visionnage", "visionnage", "chat", "chaine"][sequence % 5]
    event = {"event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"inf116/{dataset}/{sequence}")),
             "type_evenement": kind, "horodatage": iso(when),
             **{k: channel[k] for k in ["chaine_id", "categorie", "langue"]}}
    if kind == "visionnage":
        event.update(spectateur_id=f"p{rng.randrange(1, 101):03d}", duree_secondes=30.0)
        # p001, notre spectatrice de démonstration, préfère la programmation.
        if channel["categorie"] == "programmation":
            event["spectateur_id"] = "p001"
    elif kind == "chat":
        event["nb_messages"] = rng.randrange(1, 51)
    else:
        event.update(statut="terminee" if rng.random() < .1 else "en_direct",
                     nb_spectateurs=rng.randrange(10, 1000))
    return validate(event)


def validate(event):
    required = {"event_id", "type_evenement", "chaine_id", "horodatage", "categorie", "langue"}
    if not required <= event.keys() or event["type_evenement"] not in TOPICS:
        raise ValueError("Événement incomplet ou type inconnu")
    for field in ["event_id", "chaine_id", "categorie", "langue"]:
        if not isinstance(event[field], str) or not event[field]:
            raise ValueError(f"Champ invalide : {field}")
    parse_date(event["horodatage"])
    kind = event["type_evenement"]
    if kind == "visionnage" and (not isinstance(event.get("spectateur_id"), str) or not event["spectateur_id"]):
        raise ValueError("Pseudonyme du spectateur absent")
    numeric = {"visionnage": "duree_secondes", "chat": "nb_messages", "chaine": "nb_spectateurs"}[kind]
    val = event.get(numeric)
    if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val) or val < 0:
        raise ValueError(f"Mesure invalide : {numeric}")
    if kind in ["chat", "chaine"] and not isinstance(val, int):
        raise ValueError(f"Le compteur doit être un entier : {numeric}")
    if kind == "chaine" and event.get("statut") not in ["en_direct", "terminee"]:
        raise ValueError("Statut de chaîne invalide")
    allowed = set(MAPPING["properties"]) - {"ingere_le", "retard_s"}
    if not set(event) <= allowed:
        raise ValueError("Champs non prévus dans le contrat")
    return dict(event)


def routing(event):
    event = validate(event)
    key = event["spectateur_id"] if event["type_evenement"] == "visionnage" else event["chaine_id"]
    return TOPICS[event["type_evenement"]], key


def action(event, index, now=None):
    event = validate(event)
    now = now or datetime.now(timezone.utc)
    source = {**event, "ingere_le": iso(now), "retard_s": round((now - parse_date(event["horodatage"])).total_seconds(), 3)}
    # create + identifiant stable : une répétition retourne 409, sans modifier l'original.
    return {"_op_type": "create", "_index": index, "_id": event["event_id"], "_source": source}


def classify_bulk_errors(errors):
    duplicates = 0
    for item in errors:
        detail = next(iter(item.values()))
        if detail.get("status") != 409:
            raise RuntimeError(f"Échec Elasticsearch : {detail.get('status')} {detail.get('error')}")
        duplicates += 1
    return duplicates


def rank_channels(channels, preferences, activity, language="fr", limit=10):
    eligible = [c for c in channels if c.get("statut") == "en_direct" and c.get("langue") == language]
    max_pref = max([*preferences.values(), 1])
    max_chat = max([v.get("chat", 0) for v in activity.values()] + [1])
    max_audience = max([c.get("nb_spectateurs", 0) for c in eligible] + [1])
    result = []
    for channel in eligible:
        affinity = preferences.get(channel["categorie"], 0) / max_pref
        chat = activity.get(channel["chaine_id"], {}).get("chat", 0) / max_chat
        audience = channel.get("nb_spectateurs", 0) / max_audience
        score = .6 * affinity + .2 * chat + .2 * audience if preferences else .5 * chat + .5 * audience
        result.append({**channel, "score": round(score, 4), "signaux": {"affinite": affinity, "chat": chat, "audience": audience}})
    return sorted(result, key=lambda c: (-c["score"], c["chaine_id"]))[:limit]
