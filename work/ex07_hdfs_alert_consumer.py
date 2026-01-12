#!/usr/bin/env python3
"""
Exercice 7 : Stockage des alertes dans HDFS organise
Lit weather_transformed et sauvegarde dans /hdfs-data/{country}/{city}/alerts.json
"""

from kafka import KafkaConsumer
import json
import os
from hdfs import InsecureClient

# Configuration Kafka
KAFKA_BROKER = "kafka:9092"
SOURCE_TOPIC = "weather_transformed"

# Configuration HDFS
HDFS_URL = "http://namenode:9870"
HDFS_USER = "root"
HDFS_BASE_PATH = "/hdfs-data"

# Fichier temporaire local
LOCAL_BUFFER = "/tmp/alerts_buffer.json"

def create_kafka_consumer():
    """Initialise le consommateur Kafka"""
    return KafkaConsumer(
        SOURCE_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode("utf-8"))
    )

def create_hdfs_client():
    """Cree un client HDFS"""
    return InsecureClient(HDFS_URL, user=HDFS_USER)

def has_alert(record):
    """Verifie si le record contient une alerte significative"""
    wind_level = record.get("wind_alert_level", "level_0")
    heat_level = record.get("heat_alert_level", "level_0")
    return wind_level in ("level_1", "level_2") or heat_level in ("level_1", "level_2")

def save_to_hdfs(hdfs_client, record):
    """Sauvegarde un record d'alerte dans HDFS"""
    country = record.get("country", "unknown")
    city = record.get("city", "unknown")

    # Construction du chemin HDFS
    hdfs_dir = f"{HDFS_BASE_PATH}/{country}/{city}"
    hdfs_file = f"{hdfs_dir}/alerts.json"

    # Ecriture locale temporaire
    with open(LOCAL_BUFFER, "w") as f:
        f.write(json.dumps(record) + "\n")

    # Creation du repertoire et upload
    try:
        hdfs_client.makedirs(hdfs_dir)
        hdfs_client.upload(hdfs_file, LOCAL_BUFFER, overwrite=True)
        print(f"[HDFS] Sauvegarde: {hdfs_file}")
    except Exception as e:
        print(f"[ERREUR HDFS] {e}")

def run():
    """Boucle principale de consommation"""
    consumer = create_kafka_consumer()
    hdfs = create_hdfs_client()

    print(f"Consommateur HDFS demarre sur {SOURCE_TOPIC}")
    print(f"Destination: {HDFS_BASE_PATH}/{{country}}/{{city}}/alerts.json")

    try:
        for message in consumer:
            record = message.value

            if has_alert(record):
                wind_lvl = record.get("wind_alert_level", "?")
                heat_lvl = record.get("heat_alert_level", "?")
                print(f"[ALERTE] Vent:{wind_lvl} Chaleur:{heat_lvl}")

                save_to_hdfs(hdfs, record)

    except KeyboardInterrupt:
        print("\nArret du consommateur.")
    finally:
        consumer.close()

if __name__ == "__main__":
    run()
