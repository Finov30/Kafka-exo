#!/usr/bin/env python3
"""
Exercice 3 : Producteur de donnees meteo en temps reel
Interroge l'API Open-Meteo et envoie les donnees vers Kafka
"""

import requests
import json
import time
import sys
from kafka import KafkaProducer

# Configuration
BROKER_ADDRESS = "kafka:9092"
OUTPUT_TOPIC = "weather_stream"
OPENMETEO_API = "https://api.open-meteo.com/v1/forecast"

# Coordonnees par defaut (Paris)
DEFAULT_LAT = 48.8566
DEFAULT_LON = 2.3522

def get_weather_data(latitude, longitude):
    """Recupere les donnees meteo depuis Open-Meteo"""
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current_weather": "true"
    }

    try:
        response = requests.get(OPENMETEO_API, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()
        return data.get("current_weather", {})
    except requests.RequestException as err:
        print(f"[ERREUR] Requete API echouee: {err}")
        return None

def create_kafka_producer():
    """Initialise le producteur Kafka"""
    return KafkaProducer(
        bootstrap_servers=BROKER_ADDRESS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

def run():
    """Boucle principale d'envoi des donnees meteo"""
    # Recuperation des arguments lat/lon
    if len(sys.argv) >= 3:
        lat = float(sys.argv[1])
        lon = float(sys.argv[2])
    else:
        lat, lon = DEFAULT_LAT, DEFAULT_LON
        print(f"Coordonnees par defaut: lat={lat}, lon={lon}")

    producer = create_kafka_producer()
    print(f"Producteur demarre - Topic: {OUTPUT_TOPIC}")

    try:
        while True:
            weather_info = get_weather_data(lat, lon)

            if weather_info:
                producer.send(OUTPUT_TOPIC, weather_info)
                print(f"[ENVOYE] {weather_info}")

            time.sleep(60)

    except KeyboardInterrupt:
        print("\nArret du producteur meteo.")
    finally:
        producer.close()

if __name__ == "__main__":
    run()
