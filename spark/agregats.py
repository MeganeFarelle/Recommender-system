"""INF116 · Option : agrégats en flux avec Spark Structured Streaming.

Lit le topic Kafka `telemetrie`, regroupe par fenêtre de 1 minute
(temps de l'événement) et par ville, avec un watermark de 2 minutes,
puis écrit les agrégats dans l'index Elasticsearch `velia-agregats`.

Rappel de la fiche : le traitement distribué a son propre module en
5e année. Ici, on reste sur un exemple simple de bout en bout.
"""
import os

from elasticsearch import Elasticsearch, helpers
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, StringType, StructField, StructType,
                               TimestampType)

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
ES_URL = os.getenv("ES_URL", "http://elasticsearch:9200")
INDEX = "velia-agregats"

SCHEMA = StructType([
    StructField("vehicule_id", StringType()),
    StructField("type", StringType()),
    StructField("ville", StringType()),
    StructField("station_id", StringType()),
    StructField("horodatage", TimestampType()),
    StructField("batterie", DoubleType()),
    StructField("vitesse_kmh", DoubleType()),
    StructField("etat", StringType()),
])

spark = SparkSession.builder.appName("velia-agregats").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

evenements = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA)
              .option("subscribe", "telemetrie")
              .option("startingOffsets", "latest")
              .load()
              .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
              .select("e.*"))

agregats = (evenements
            .withWatermark("horodatage", "2 minutes")
            .groupBy(F.window("horodatage", "1 minute"), "ville")
            .agg(F.count("*").alias("nb_evenements"),
                 F.round(F.avg("batterie"), 1).alias("batterie_moyenne"),
                 F.sum(F.when(F.col("etat") == "en_trajet", 1).otherwise(0)).alias("nb_en_trajet")))


def ecrire_lot(lot, id_lot):
    """Écrit un micro-batch dans Elasticsearch (identifiant stable = idempotent)."""
    lignes = lot.collect()
    if not lignes:
        return
    es = Elasticsearch(ES_URL)
    actions = [{
        "_index": INDEX,
        "_id": f'{r["ville"]}_{r["window"]["start"].isoformat()}',
        "_source": {
            "ville": r["ville"],
            "horodatage": r["window"]["start"].isoformat() + "Z",
            "fin_fenetre": r["window"]["end"].isoformat() + "Z",
            "nb_evenements": r["nb_evenements"],
            "batterie_moyenne": r["batterie_moyenne"],
            "nb_en_trajet": r["nb_en_trajet"],
        },
    } for r in lignes]
    helpers.bulk(es, actions)
    print(f"Lot {id_lot} : {len(actions)} agrégats écrits", flush=True)


requete = (agregats.writeStream
           .outputMode("update")
           .foreachBatch(ecrire_lot)
           .option("checkpointLocation", "/tmp/checkpoints/agregats")
           .trigger(processingTime="20 seconds")
           .start())
requete.awaitTermination()
