#!/usr/bin/env python3
"""
Exercice 1 : Producteur Kafka simple
Envoie des messages de test sur le topic weather_stream
"""

from kafka import KafkaProducer
import json
import time
import sys

# Configuration du broker Kafka
BROKER_ADDRESS = "kafka:9092"
TARGET_TOPIC = "weather_stream"

def create_producer():
    """Initialise et retourne un producteur Kafka"""
    return KafkaProducer(
        bootstrap_servers=BROKER_ADDRESS,
        value_serializer=lambda data: json.dumps(data).encode("utf-8")
    )

def send_messages(producer, nb_messages=5):
    """Envoie une serie de messages de test"""
    for index in range(nb_messages):
        payload = {"msg": f"Hello Kafka {index}"}
        producer.send(TARGET_TOPIC, payload)
        print(f"[SENT] Message {index}: {payload}")
        time.sleep(1)

    producer.flush()

def run():
    """Point d'entree principal"""
    print(f"Demarrage du producteur sur {TARGET_TOPIC}...")

    kafka_producer = create_producer()

    try:
        send_messages(kafka_producer)
    finally:
        kafka_producer.close()
        print("Producteur ferme.")

if __name__ == "__main__":
    run()
