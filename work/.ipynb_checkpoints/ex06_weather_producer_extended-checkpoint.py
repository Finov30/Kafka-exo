#!/usr/bin/env python3
"""
Exercice 6 : Extension du producteur avec ville et pays
Utilise l'API Geocoding Open-Meteo pour obtenir les coordonnees
"""

import requests
import json
import time
import sys
from kafka import KafkaProducer

# Configuration
KAFKA_BROKER = "kafka:9092"
TOPIC_NAME = "weather_stream"
GEOCODING_API = "https://geocoding-api.open-meteo.com/v1/search"
WEATHER_API = "https://api.open-meteo.com/v1/forecast"

def get_location_coords(city_name):
    """Obtient les coordonnees et infos de localisation via l'API Geocoding"""
    params = {"name": city_name, "count": 1, "language": "fr"}

    try:
        resp = requests.get(GEOCODING_API, params=params, timeout=10)
        resp.raise_for_status()
        results = resp.json().get("results", [])

        if results:
            location = results[0]
            return {
                "latitude": location["latitude"],
                "longitude": location["longitude"],
                "city": location.get("name", city_name),
                "country": location.get("country", "Unknown")
            }
    except requests.RequestException as e:
        print(f"[ERREUR] Geocoding: {e}")

    return None

def fetch_current_weather(lat, lon):
    """Recupere la meteo actuelle pour des coordonnees donnees"""
    params = {
        "latitude": lat,
        "longitude": lon,
        "current_weather": "true"
    }

    try:
        resp = requests.get(WEATHER_API, params=params, timeout=10)
        resp.raise_for_status()
        return resp.json().get("current_weather", {})
    except requests.RequestException as e:
        print(f"[ERREUR] Weather API: {e}")
        return None

def init_producer():
    """Cree le producteur Kafka"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda x: json.dumps(x).encode("utf-8")
    )

def run():
    """Fonction principale"""
    if len(sys.argv) < 2:
        print("Usage: python weather_producer_extended.py <ville> [pays]")
        print("Exemple: python weather_producer_extended.py Paris France")
        sys.exit(1)

    city = sys.argv[1]
    country_filter = sys.argv[2] if len(sys.argv) > 2 else None

    # Obtenir les coordonnees
    location = get_location_coords(city)
    if not location:
        print(f"Impossible de trouver: {city}")
        sys.exit(1)

    print(f"Localisation trouvee: {location['city']}, {location['country']}")

    producer = init_producer()
    print(f"Demarrage du streaming meteo vers {TOPIC_NAME}")

    try:
        while True:
            weather = fetch_current_weather(location["latitude"], location["longitude"])

            if weather:
                # Enrichissement avec les infos de localisation
                message = {
                    **weather,
                    "city": location["city"],
                    "country": location["country"],
                    "latitude": location["latitude"],
                    "longitude": location["longitude"]
                }

                producer.send(TOPIC_NAME, message)
                print(f"[ENVOYE] {message}")

            time.sleep(60)

    except KeyboardInterrupt:
        print("\nArret demande.")
    finally:
        producer.close()
        print("Producteur ferme.")

if __name__ == "__main__":
    run()
