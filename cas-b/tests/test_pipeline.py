"""Tests des garanties métier et de la fenêtre critique écriture / commit."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from app.events import CHANNELS, MAPPING, action, classify_bulk_errors, make_event, rank_channels, routing, validate
from app.collector import Checkpoint, publish_page
from app.indexer import write_then_commit
from app.recommendations import recommend


class Message:
    def __init__(self, event, offset=0, partition=0): self.event, self.n, self.p = event, offset, partition
    def value(self): return json.dumps(self.event).encode()
    def topic(self): return routing(self.event)[0]
    def partition(self): return self.p
    def offset(self): return self.n


class Consumer:
    def __init__(self): self.commits = []
    def commit(self, **args): self.commits.append(args)


class PipelineTests(unittest.TestCase):
    def setUp(self): self.now = datetime.now(timezone.utc)

    def test_key_groups_viewer_or_channel(self):
        for n in range(100):
            evt = make_event(n, self.now)
            topic, key = routing(evt)
            self.assertEqual(key, evt["spectateur_id"] if evt["type_evenement"] == "visionnage" else evt["chaine_id"])
            self.assertTrue(topic)

    def test_replay_preserves_source_id_and_timestamp(self):
        event = make_event(1, self.now - timedelta(days=364))
        first = action(event, "test", self.now)
        again = action(event, "test", self.now + timedelta(seconds=5))
        self.assertEqual(first["_id"], again["_id"])
        self.assertEqual(first["_source"]["horodatage"], again["_source"]["horodatage"])
        self.assertEqual(first["_op_type"], "create")
        self.assertEqual(MAPPING["properties"]["horodatage"]["type"], "date")

    def test_invalid_api_data_cannot_pass_silently(self):
        event = make_event(1, self.now)
        for key, value in [("duree_secondes", -1), ("duree_secondes", float("nan")), ("horodatage", "2026-01-01"), ("texte_chat", "contenu exclu")]:
            with self.assertRaises(ValueError): validate({**event, key: value})

    def test_delivery_failure_does_not_confirm_page(self):
        class Producer:
            def produce(self, *args, **kwargs): kwargs["callback"]("indisponible", None)
            def poll(self, timeout): pass
            def flush(self, timeout): return 0
        with self.assertRaises(RuntimeError): publish_page(Producer(), [make_event(1, self.now)])

    def test_checkpoint_records_only_explicitly_saved_cursor(self):
        # Répertoire conservé : aucune suppression automatique d'artefacts de test.
        path = Path(tempfile.mkdtemp(prefix="inf116-casb-test-")) / "checkpoint.sqlite"
        state = Checkpoint(str(path))
        self.assertEqual(state.read(), 0)
        state.save(200); state.save(400)
        self.assertEqual(state.read(), 400)
        self.assertEqual(state.db.execute("SELECT COUNT(*) FROM checkpoints").fetchone()[0], 2)
        state.db.close()

    def test_write_failure_never_commits(self):
        consumer = Consumer()
        def bulk(*args, **kwargs): return 0, [{"create": {"status": 429, "error": "surcharge"}}]
        with self.assertRaises(RuntimeError):
            write_then_commit(None, consumer, [Message(make_event(1, self.now))], "test", bulk, lambda *a: a)
        self.assertEqual(consumer.commits, [])

    def test_crash_after_write_and_replay_creates_one_document(self):
        documents = {}; consumer = Consumer()
        marker = Path(tempfile.mkdtemp(prefix="inf116-casb-crash-")) / "crash.once"
        messages = [Message(make_event(1, self.now), 8)]
        def bulk(es, actions, **kwargs):
            errors = []; inserted = 0
            for entry in actions:
                if entry["_id"] in documents: errors.append({"create": {"status": 409}})
                else: documents[entry["_id"]] = entry["_source"]; inserted += 1
            return inserted, errors
        with self.assertRaises(RuntimeError):
            write_then_commit(None, consumer, messages, "test", bulk, lambda *a: a, str(marker))
        self.assertEqual(len(documents), 1); self.assertEqual(consumer.commits, [])
        before = dict(documents)
        self.assertEqual(write_then_commit(None, consumer, messages, "test", bulk, lambda *a: a, str(marker)), (0, 1))
        self.assertEqual(documents, before)
        self.assertEqual(consumer.commits[0]["offsets"][0][-1], 9)

    def test_commit_uses_next_offset_for_every_partition(self):
        consumer = Consumer()
        messages = [Message(make_event(1, self.now), 7, 0), Message(make_event(2, self.now), 12, 1), Message(make_event(6, self.now), 9, 0)]
        write_then_commit(None, consumer, messages, "test", lambda *a, **k: (3, []), lambda *a: a)
        self.assertEqual({o[1]: o[2] for o in consumer.commits[0]["offsets"]}, {0: 10, 1: 13})

    def test_duplicate_is_allowed_but_other_bulk_errors_fail(self):
        self.assertEqual(classify_bulk_errors([{"create": {"status": 409}}]), 1)
        with self.assertRaises(RuntimeError): classify_bulk_errors([{"create": {"status": 400}}])

    def test_recommendations_filter_closed_channels_and_language(self):
        channels = [{**c, "statut": "en_direct", "nb_spectateurs": 50} for c in CHANNELS]
        channels[0]["statut"] = "terminee"
        ranked = rank_channels(channels, {"programmation": 100}, {}, "fr", 10)
        self.assertLessEqual(len(ranked), 10)
        self.assertTrue(all(c["statut"] == "en_direct" and c["langue"] == "fr" for c in ranked))
        self.assertEqual(ranked[0]["categorie"], "programmation")

    def test_cold_start_uses_popularity(self):
        channels = [{**CHANNELS[0], "statut": "en_direct", "nb_spectateurs": 5},
                    {**CHANNELS[1], "statut": "en_direct", "nb_spectateurs": 100}]
        self.assertEqual(rank_channels(channels, {}, {}, "fr")[0]["nb_spectateurs"], 100)

    def test_api_explains_cold_start_with_actual_weights(self):
        es = Mock()
        es.search.side_effect = [{"aggregations": {"categories": {"buckets": []}}},
                                 {"aggregations": {"chaines": {"buckets": []}}}]
        channels = [{**CHANNELS[0], "statut": "en_direct", "nb_spectateurs": 100}]
        with patch("app.recommendations.get_json", return_value={"channels": channels}):
            result = recommend(es, "nouveau-spectateur")
        self.assertEqual(result["mode"], "popularite")
        self.assertEqual(result["poids"], {"chat": .5, "audience": .5})

    def test_api_explains_personalised_weights(self):
        es = Mock()
        es.search.side_effect = [{"aggregations": {"categories": {"buckets": [{"key": "programmation", "duree": {"value": 100}}]}}},
                                 {"aggregations": {"chaines": {"buckets": []}}}]
        with patch("app.recommendations.get_json", return_value={"channels": []}):
            result = recommend(es, "p001")
        self.assertEqual(result["mode"], "personnalise")
        self.assertEqual(result["poids"], {"affinite": .6, "chat": .2, "audience": .2})


if __name__ == "__main__": unittest.main()
