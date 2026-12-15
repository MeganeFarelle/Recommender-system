"""Importe cinq visualisations natives, sans remplacer un tableau déjà présent."""
import json
import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen

URL = os.getenv("KIBANA_URL", "http://kibana:5601")
VIEW = "casb-events-v2"
DASHBOARD = "casb-dashboard-v2"


def visualization(id, title, kind, aggs, query="", params=None):
    state = {"title": title, "type": kind, "params": params or {}, "aggs": aggs}
    return {"type": "visualization", "id": id, "attributes": {
        "title": title, "visState": json.dumps(state), "uiStateJSON": "{}", "description": "INF116, cas B, données de démonstration",
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
                                                                 "query": {"query": query, "language": "kuery"}, "filter": []})}},
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": VIEW}]}


def agg(id, kind, schema, **params):
    return {"id": str(id), "enabled": True, "type": kind, "schema": schema, "params": params}


def objects():
    result = [{"type": "index-pattern", "id": VIEW, "attributes": {"title": "casb-evenements", "name": "Cas B, événements", "timeFieldName": "horodatage"}}]
    visuals = [
        visualization("casb-volume-v2", "Événements par intervalle temporel", "histogram", [
            agg(1, "count", "metric"), agg(2, "date_histogram", "segment", field="horodatage", interval="auto", min_doc_count=0)],
            params={"addLegend": False, "addTooltip": True}),
        visualization("casb-categories-v2", "Temps regardé par catégorie, secondes", "pie", [
            agg(1, "sum", "metric", field="duree_secondes"),
            agg(2, "terms", "segment", field="categorie", size=10, order="desc", orderBy="1")],
            'type_evenement : "visionnage"', {"addLegend": True, "addTooltip": True, "isDonut": True}),
        visualization("casb-chat-v2", "Messages de chat par chaîne", "horizontal_bar", [
            agg(1, "sum", "metric", field="nb_messages"),
            agg(2, "terms", "segment", field="chaine_id", size=20, order="desc", orderBy="1")], 'type_evenement : "chat"',
            {"addLegend": False, "addTooltip": True}),
        visualization("casb-audience-v2", "Audience observée, maximum par intervalle", "line", [
            agg(1, "max", "metric", field="nb_spectateurs"),
            agg(2, "date_histogram", "segment", field="horodatage", interval="auto", min_doc_count=1),
            agg(3, "terms", "group", field="chaine_id", size=5, order="desc", orderBy="1")], 'type_evenement : "chaine"',
            {"addLegend": True, "addTooltip": True}),
        visualization("casb-chaines-v2", "Dernier état et dernière audience par chaîne", "table", [
            agg(1, "top_hits", "metric", field="statut", aggregate="concat", size=1, sortField="horodatage", sortOrder="desc"),
            agg(2, "top_hits", "metric", field="nb_spectateurs", aggregate="concat", size=1, sortField="horodatage", sortOrder="desc"),
            agg(3, "terms", "bucket", field="chaine_id", size=20, order="asc", orderBy="_key")], 'type_evenement : "chaine"',
            {"perPage": 20, "showPartialRows": False, "showMetricsAtAllLevels": False}),
    ]
    result.extend(visuals)
    panels = []
    refs = []
    for i, visual in enumerate(visuals):
        ref = f"panel_{i}"
        panels.append({"panelIndex": str(i + 1), "type": "visualization", "panelRefName": ref,
                       "embeddableConfig": {}, "gridData": {"x": (i % 2) * 24, "y": (i // 2) * 15, "w": 48 if i == 4 else 24, "h": 15, "i": str(i + 1)}})
        refs.append({"name": ref, "type": "visualization", "id": visual["id"]})
    result.append({"type": "dashboard", "id": DASHBOARD, "attributes": {
        "title": "Cas B, activité et recommandations", "description": "Données fictives, historique annuel réduit et flux continu. API de recommandation : localhost:8012.",
        "panelsJSON": json.dumps(panels), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
        "timeRestore": True, "timeFrom": "now-1y", "timeTo": "now", "refreshInterval": {"pause": False, "value": 10000},
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}}, "references": refs})
    return result


def main():
    try:
        with urlopen(URL + "/api/saved_objects/dashboard/" + DASHBOARD, timeout=30):
            print("Tableau existant conservé, aucune modification."); return
    except HTTPError as exc:
        if exc.code != 404: raise
    boundary = "inf116casb-import"
    content = "\n".join(json.dumps(obj, ensure_ascii=False) for obj in objects()) + "\n"
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"casb.ndjson\"\r\n"
            "Content-Type: application/ndjson\r\n\r\n" + content + f"\r\n--{boundary}--\r\n").encode()
    req = Request(URL + "/api/saved_objects/_import?overwrite=false", data=body,
                  headers={"kbn-xsrf": "true", "Content-Type": "multipart/form-data; boundary=" + boundary})
    with urlopen(req, timeout=90) as response: report = json.load(response)
    if not report.get("success"): raise RuntimeError(json.dumps(report))
    print(json.dumps({"objets_importes": report.get("successCount"), "dashboard": DASHBOARD}))


if __name__ == "__main__": main()
