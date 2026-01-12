#!/usr/bin/env python3
"""
Exercice 2 : Consommateur Kafka
Lit les messages en temps reel depuis un topic passe en argument
"""

from kafka import KafkaConsumer
import json
import sys

# Configuration Kafka
BROKER_ADDRESS = "kafka:9092"

def create_consumer(topic_name):
    """Cree un consommateur Kafka pour le topic specifie"""
    return KafkaConsumer(
        topic_name,
        bootstrap_servers=BROKER_ADDRESS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8"))
    )

def consume_messages(consumer):
    """Boucle de lecture des messages"""
    print("En attente de messages...")
    for record in consumer:
        print(f"[RECU] {record.value}")

def run():
    """Point d'entree principal"""
    if len(sys.argv) < 2:
        topic = "weather_stream"
        print(f"Aucun topic specifie, utilisation par defaut: {topic}")
    else:
        topic = sys.argv[1]

    print(f"Connexion au topic: {topic}")

    kafka_consumer = create_consumer(topic)

    try:
        consume_messages(kafka_consumer)
    except KeyboardInterrupt:
        print("\nArret du consommateur.")
    finally:
        kafka_consumer.close()

if __name__ == "__main__":
    run()
