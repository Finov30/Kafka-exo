#!/usr/bin/env python3
"""
Exercice 9 : Recuperation de series historiques longues (10 ans)
Telecharge les donnees depuis l'API archive Open-Meteo
"""

import requests
import json
import sys
from datetime import datetime, timedelta
from kafka import KafkaProducer
from hdfs import InsecureClient

# Configuration
KAFKA_BROKER = "kafka:9092"
OUTPUT_TOPIC = "weather_history_raw"
ARCHIVE_API = "https://archive-api.open-meteo.com/v1/archive"
GEOCODING_API = "https://geocoding-api.open-meteo.com/v1/search"

# HDFS
HDFS_URL = "http://namenode:9870"
HDFS_USER = "root"
HDFS_BASE = "/hdfs-data"

def get_city_coordinates(city_name):
    """Obtient les coordonnees d'une ville"""
    params = {"name": city_name, "count": 1}

    resp = requests.get(GEOCODING_API, params=params, timeout=10)
    resp.raise_for_status()
    results = resp.json().get("results", [])

    if results:
        loc = results[0]
        return {
            "lat": loc["latitude"],
            "lon": loc["longitude"],
            "city": loc.get("name", city_name),
            "country": loc.get("country", "Unknown")
        }
    return None

def fetch_historical_data(lat, lon, start_date, end_date):
    """Recupere les donnees historiques depuis l'API archive"""
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": start_date,
        "end_date": end_date,
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max"
    }

    resp = requests.get(ARCHIVE_API, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()

def init_kafka_producer():
    """Cree le producteur Kafka"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda x: json.dumps(x).encode("utf-8")
    )

def init_hdfs_client():
    """Cree le client HDFS"""
    return InsecureClient(HDFS_URL, user=HDFS_USER)

def save_to_hdfs(hdfs_client, data, country, city):
    """Sauvegarde les donnees brutes dans HDFS"""
    hdfs_path = f"{HDFS_BASE}/{country}/{city}/weather_history_raw.json"

    local_tmp = "/tmp/history_raw.json"
    with open(local_tmp, "w") as f:
        json.dump(data, f)

    hdfs_client.makedirs(f"{HDFS_BASE}/{country}/{city}")
    hdfs_client.upload(hdfs_path, local_tmp, overwrite=True)
    print(f"[HDFS] Sauvegarde: {hdfs_path}")

def run():
    """Point d'entree principal"""
    if len(sys.argv) < 2:
        print("Usage: python historical_data_producer.py <ville>")
        print("Exemple: python historical_data_producer.py Paris")
        sys.exit(1)

    city_name = sys.argv[1]

    # Obtenir les coordonnees
    location = get_city_coordinates(city_name)
    if not location:
        print(f"Ville non trouvee: {city_name}")
        sys.exit(1)

    print(f"Ville: {location['city']}, {location['country']}")
    print(f"Coordonnees: {location['lat']}, {location['lon']}")

    # Calculer la periode (10 ans)
    end_date = datetime.now() - timedelta(days=5)
    start_date = end_date - timedelta(days=365*10)

    start_str = start_date.strftime("%Y-%m-%d")
    end_str = end_date.strftime("%Y-%m-%d")

    print(f"Periode: {start_str} -> {end_str}")
    print("Telechargement des donnees historiques...")

    # Recuperation des donnees
    historical = fetch_historical_data(
        location["lat"], location["lon"],
        start_str, end_str
    )

    if not historical or "daily" not in historical:
        print("Erreur: pas de donnees recues")
        sys.exit(1)

    daily = historical["daily"]
    nb_records = len(daily.get("time", []))
    print(f"Donnees recues: {nb_records} jours")

    # Initialisation des clients
    producer = init_kafka_producer()
    hdfs = init_hdfs_client()

    # Envoi vers Kafka (message par message)
    print("Envoi vers Kafka...")
    for i in range(nb_records):
        record = {
            "date": daily["time"][i],
            "temp_max": daily["temperature_2m_max"][i],
            "temp_min": daily["temperature_2m_min"][i],
            "precipitation": daily["precipitation_sum"][i],
            "wind_max": daily["wind_speed_10m_max"][i],
            "city": location["city"],
            "country": location["country"]
        }
        producer.send(OUTPUT_TOPIC, record)

    producer.flush()
    producer.close()
    print(f"[KAFKA] {nb_records} messages envoyes sur {OUTPUT_TOPIC}")

    # Sauvegarde HDFS
    save_to_hdfs(hdfs, historical, location["country"], location["city"])

    print("Terminé")

if __name__ == "__main__":
    run()
