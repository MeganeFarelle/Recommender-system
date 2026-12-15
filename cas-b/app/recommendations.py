"""API de classement explicable, profils de sept jours, directs actifs uniquement."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from urllib.parse import parse_qs, urlparse

from .collector import get_json
from .events import rank_channels


def recommend(es, viewer, language="fr", limit=10):
    index = os.getenv("INDEX", "casb-evenements")
    pref = es.search(index=index, size=0, query={"bool": {"filter": [
        {"term": {"type_evenement": "visionnage"}}, {"term": {"spectateur_id": viewer}},
        {"range": {"horodatage": {"gte": "now-7d", "lte": "now"}}}]}},
        aggs={"categories": {"terms": {"field": "categorie", "size": 50}, "aggs": {"duree": {"sum": {"field": "duree_secondes"}}}}})
    preferences = {bucket["key"]: bucket["duree"]["value"] for bucket in pref["aggregations"]["categories"]["buckets"]}
    response = es.search(index=index, size=0, query={"bool": {"filter": [
        {"term": {"type_evenement": "chat"}}, {"range": {"horodatage": {"gte": "now-5m", "lte": "now"}}}]}},
        aggs={"chaines": {"terms": {"field": "chaine_id", "size": 1000}, "aggs": {"messages": {"sum": {"field": "nb_messages"}}}}})
    activity = {bucket["key"]: {"chat": bucket["messages"]["value"]} for bucket in response["aggregations"]["chaines"]["buckets"]}
    # Le statut actif vient directement du catalogue actuel de la source.
    channels = get_json(os.getenv("SOURCE_API_URL", "http://source-api:8000") + "/channels")["channels"]
    return {"spectateur_id": viewer, "mode": "personnalise" if preferences else "popularite",
            "fenetre_profil": "7 jours", "poids": ({"affinite": .6, "chat": .2, "audience": .2}
                                                    if preferences else {"chat": .5, "audience": .5}),
            "recommendations": rank_channels(channels, preferences, activity, language, limit)}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urlparse(self.path); q = parse_qs(parsed.query)
        try:
            if parsed.path == "/health":
                self.server.es.info(); result = {"status": "ok"}; status = 200
            elif parsed.path == "/recommendations":
                viewer = q.get("viewer_id", ["p001"])[0]
                limit = int(q.get("limit", [10])[0])
                if not 1 <= limit <= 10 or len(viewer) > 100: raise ValueError("Paramètres invalides")
                result = recommend(self.server.es, viewer, q.get("lang", ["fr"])[0], limit); status = 200
            else: result = {"error": "Route inconnue"}; status = 404
        except ValueError as exc: result = {"error": str(exc)}; status = 400
        except Exception as exc:
            print(f"Recommandation indisponible : {type(exc).__name__}", flush=True)
            result = {"error": "Données ou service source indisponibles"}; status = 503
        body = json.dumps(result, ensure_ascii=False).encode()
        self.send_response(status); self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)

    def log_message(self, fmt, *args): pass


def main():
    from elasticsearch import Elasticsearch
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    server.es = Elasticsearch(os.getenv("ES_URL", "http://elasticsearch:9200"), request_timeout=10)
    server.serve_forever()


if __name__ == "__main__": main()
