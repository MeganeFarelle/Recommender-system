"""API locale de démonstration. Aucune connexion à Twitch, aucune donnée réelle."""
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from urllib.parse import parse_qs, urlparse
import uuid

from .events import CHANNELS, iso, make_event, parse_date

DB = os.getenv("SOURCE_DB", "/data/source.sqlite")
PAUSED = threading.Event()
LOCK = threading.RLock()
SOURCE_ID = str(uuid.uuid4())


def connect():
    conn = sqlite3.connect(DB, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def append_events(events):
    with LOCK, connect() as db:
        db.executemany("INSERT OR IGNORE INTO events(event_id, horodatage, payload) VALUES(?,?,?)",
                       [(e["event_id"], e["horodatage"], json.dumps(e)) for e in events])


def initialize():
    Path(DB).parent.mkdir(parents=True, exist_ok=True)
    with connect() as db:
        db.execute("CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT UNIQUE NOT NULL, horodatage TEXT NOT NULL, payload TEXT NOT NULL)")
        db.execute("CREATE INDEX IF NOT EXISTS event_time ON events(horodatage)")
        exists = db.execute("SELECT 1 FROM events LIMIT 1").fetchone()
    if not exists:
        anchor = datetime.now(timezone.utc).replace(hour=12, minute=0, second=0, microsecond=0)
        count = int(os.getenv("HISTORY_EVENTS_PER_DAY", "20"))
        events = [make_event(day * count + n, anchor - timedelta(days=day, seconds=n), "historique-v1")
                  for day in range(365, 0, -1) for n in range(count)]
        append_events(sorted(events, key=lambda e: e["horodatage"]))
    now = datetime.now(timezone.utc)
    append_events([{"event_id": str(uuid.uuid4()), "type_evenement": "chaine", "horodatage": iso(now),
                    **{k: channel[k] for k in ["chaine_id", "categorie", "langue"]},
                    "statut": "en_direct", "nb_spectateurs": 50 + i * 10}
                   for i, channel in enumerate(CHANNELS)])


def page(after=0, limit=200, since=None, until=None):
    clauses, params = ["seq > ?"], [after]
    for value, comparison in [(since, ">="), (until, "<=")]:
        if value:
            clauses.append(f"horodatage {comparison} ?")
            params.append(iso(parse_date(value)))
    with connect() as db:
        rows = db.execute("SELECT seq,payload FROM events WHERE " + " AND ".join(clauses) + " ORDER BY seq LIMIT ?", params + [limit + 1]).fetchall()
    visible = rows[:limit]
    return {"events": [json.loads(row[1]) for row in visible], "next_cursor": visible[-1][0] if visible else after,
            "has_more": len(rows) > limit}


def catalogue():
    with connect() as db:
        rows = db.execute("SELECT payload FROM events WHERE json_extract(payload,'$.type_evenement')='chaine' ORDER BY horodatage DESC,seq DESC").fetchall()
    latest = {}
    for row in rows:
        event = json.loads(row[0]); latest.setdefault(event["chaine_id"], event)
        if len(latest) == len(CHANNELS): break
    return [{**c, **{k: latest.get(c["chaine_id"], {}).get(k) for k in ["statut", "nb_spectateurs", "horodatage"]}} for c in CHANNELS]


def live():
    sequence = 0
    rate = float(os.getenv("EVENTS_PER_SECOND", "20"))
    while True:
        with LOCK:
            if not PAUSED.is_set():
                event = make_event(sequence, datetime.now(timezone.utc), SOURCE_ID)
                append_events([event]); sequence += 1
        time.sleep(1 / max(rate, .1))


class Handler(BaseHTTPRequestHandler):
    def send(self, value, status=200):
        body = json.dumps(value, ensure_ascii=False).encode()
        self.send_response(status); self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path); q = parse_qs(parsed.query)
        try:
            if parsed.path == "/health":
                with connect() as db: count = db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
                self.send({"status": "ok", "source": "simulation locale", "events": count, "paused": PAUSED.is_set()})
            elif parsed.path == "/events":
                after = int(q.get("after", [0])[0]); limit = int(q.get("limit", [200])[0])
                if after < 0 or not 1 <= limit <= 1000: raise ValueError("Curseur ou limite invalide")
                self.send(page(after, limit, q.get("since", [None])[0], q.get("until", [None])[0]))
            elif parsed.path == "/channels": self.send({"channels": catalogue()})
            else: self.send({"error": "Route inconnue"}, 404)
        except (ValueError, KeyError) as exc: self.send({"error": str(exc)}, 400)

    def do_POST(self):
        if self.path == "/simulation/pause":
            PAUSED.set()
            # Barrière : attend aussi l'écriture d'un événement éventuellement en cours.
            with LOCK: pass
        elif self.path == "/simulation/resume": PAUSED.clear()
        else: return self.send({"error": "Route inconnue"}, 404)
        self.send({"paused": PAUSED.is_set()})

    def log_message(self, fmt, *args):
        pass


def main():
    initialize()
    threading.Thread(target=live, daemon=True).start()
    print("API fictive cas B, port 8000, historique et flux accessibles par HTTP", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()


if __name__ == "__main__": main()
