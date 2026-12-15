"""Vérification réelle de la chaîne. Aucun conteneur, volume ou index n'est supprimé."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import uuid

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "http://127.0.0.1:8011"
ES = "http://127.0.0.1:9201"
RECOMMENDATIONS = "http://127.0.0.1:8012"


def http(url, method="GET", data=None):
    req = Request(url, method=method, data=json.dumps(data).encode() if data is not None else None,
                  headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=30) as response: return json.load(response)


def compose(*args):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, timeout=90, check=True).stdout.strip()


def wait_for(check, description, timeout=180):
    end = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < end:
        try:
            value = check()
            if value: return value
        except Exception as exc: last_error = str(exc)
        time.sleep(2)
    raise TimeoutError(f"Délai dépassé : {description}. Dernière erreur : {last_error}")


def lag(group="casb-indexeur"):
    return json.loads(compose("exec", "-T", "indexeur", "python", "-m", "app.lag", group))


def caught_up(group="casb-indexeur"):
    result = lag(group)
    return result if result["complet"] and result["lag"] == 0 else None


def count():
    http(ES + "/casb-evenements/_refresh", "POST")
    return http(ES + "/casb-evenements/_count")["count"]


def digest():
    """Empreinte de tous les documents, y compris les métadonnées d'ingestion."""
    accumulator = hashlib.sha256(); after = None; total = 0
    while True:
        query = {"size": 1000, "sort": [{"event_id": "asc"}], "query": {"match_all": {}}}
        if after is not None: query["search_after"] = after
        hits = http(ES + "/casb-evenements/_search", "POST", query)["hits"]["hits"]
        if not hits: break
        for hit in hits:
            accumulator.update(json.dumps([hit["_id"], hit["_source"]], sort_keys=True, separators=(",", ":")).encode())
        total += len(hits); after = hits[-1]["sort"]
    return {"documents": total, "sha256": accumulator.hexdigest()}


def main():
    report = {"date_utc": datetime.now(timezone.utc).isoformat(), "source": "API locale fictive", "tests": []}
    original_pause = http(SOURCE + "/health")["paused"]
    test_container = None
    indexer_stopped = False
    try:
        http(SOURCE + "/simulation/pause", "POST")
        expected = http(SOURCE + "/health")["events"]
        wait_for(lambda: count() == expected, "collecte et indexation de toute la source")
        wait_for(caught_up, "offsets validés du groupe principal")
        before = digest()
        assert before["documents"] == expected
        mapping = http(ES + "/casb-evenements/_mapping")["casb-evenements"]["mappings"]["properties"]
        assert mapping["horodatage"]["type"] == "date" and mapping["event_id"]["type"] == "keyword"
        report["tests"].append({"test": "source_complete_et_mapping", "resultat": "ok", "documents": expected})

        group = "casb-rejeu-" + uuid.uuid4().hex[:8]
        test_container = "inf116-" + group
        compose("run", "-d", "--no-deps", "--name", test_container, "-e", "GROUPE=" + group, "indexeur")
        wait_for(lambda: caught_up(group), "nouveau groupe, relecture des neuf partitions")
        after = digest()
        assert after == before, "Le rejeu Kafka a modifié ou dupliqué des documents"
        subprocess.run(["docker", "stop", test_container], check=True, capture_output=True, timeout=30)
        report["tests"].append({"test": "rejeu_kafka_nouveau_groupe", "resultat": "ok", **after, "conteneur_conserve": test_container})

        until = datetime.now(timezone.utc).isoformat()
        compose("exec", "-T", "collecteur", "python", "-m", "app.collector", "--replay", "--until", until)
        wait_for(caught_up, "rejeu API indexé")
        after_api = digest()
        assert after_api == before, "Le rejeu API a modifié ou dupliqué des documents"
        report["tests"].append({"test": "rejeu_api_historique", "resultat": "ok", **after_api})

        compose("stop", "indexeur"); indexer_stopped = True
        http(SOURCE + "/simulation/resume", "POST")
        time.sleep(3)
        http(SOURCE + "/simulation/pause", "POST")
        new_expected = http(SOURCE + "/health")["events"]
        assert new_expected > expected, "La source ne produit pas pendant l'arrêt de l'indexeur"
        assert count() == expected, "Le compteur change alors que l'indexeur est arrêté"
        compose("start", "indexeur"); indexer_stopped = False
        wait_for(lambda: count() == new_expected, "rattrapage après arrêt de l'indexeur")
        wait_for(caught_up, "validation des offsets après reprise")
        report["tests"].append({"test": "arret_reprise_sans_perte", "resultat": "ok", "avant": expected, "apres": new_expected})

        for viewer in ["p001", "nouveau-spectateur"]:
            result = http(RECOMMENDATIONS + "/recommendations?" + urlencode({"viewer_id": viewer, "limit": 10, "lang": "fr"}))
            recommendations = result["recommendations"]
            assert 0 < len(recommendations) <= 10
            assert all(c["statut"] == "en_direct" and c["langue"] == "fr" for c in recommendations)
            assert result["mode"] == ("personnalise" if viewer == "p001" else "popularite")
            report["tests"].append({"test": "recommandations_" + result["mode"], "resultat": "ok", "nombre": len(recommendations)})

        dashboard = http("http://127.0.0.1:5602/api/saved_objects/dashboard/casb-dashboard-v2")
        assert len(json.loads(dashboard["attributes"]["panelsJSON"])) == 5
        report["tests"].append({"test": "tableau_de_bord_cinq_panneaux", "resultat": "ok"})
        report["statut"] = "ok"
    finally:
        if indexer_stopped: compose("start", "indexeur")
        if not original_pause: http(SOURCE + "/simulation/resume", "POST")
        if test_container:
            subprocess.run(["docker", "stop", test_container], capture_output=True, timeout=30)
        directory = ROOT / "verification"; directory.mkdir(exist_ok=True)
        path = directory / ("verification-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + ".json")
        with path.open("x") as output: json.dump(report, output, ensure_ascii=False, indent=2)
        print(json.dumps(report, ensure_ascii=False, indent=2)); print("Rapport :", path)


if __name__ == "__main__": main()
