#!/usr/bin/env python3
"""
Exercice 8 : Visualisation et agregation des logs meteo
Consomme les donnees HDFS et genere des visualisations
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, max, min, hour
import matplotlib.pyplot as plt
import os

# Configuration
HDFS_ALERTS_PATH = "hdfs://namenode:9000/hdfs-data/*/*/alerts.json"
OUTPUT_DIR = "/tmp/weather_charts"

def init_spark():
    """Initialise Spark avec support HDFS"""
    return SparkSession.builder \
        .appName("MeteoVisualization") \
        .master("local[*]") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
        .getOrCreate()

def load_weather_data(spark):
    """Charge les donnees d'alertes depuis HDFS"""
    try:
        df = spark.read.json(HDFS_ALERTS_PATH)
        return df
    except Exception as e:
        print(f"[ERREUR] Chargement HDFS: {e}")
        return None

def plot_temperature_evolution(df):
    """Graphique de l'evolution de la temperature"""
    temp_data = df.select("event_time", "temperature") \
        .orderBy("event_time") \
        .toPandas()

    plt.figure(figsize=(12, 6))
    plt.plot(temp_data["event_time"], temp_data["temperature"], 'b-')
    plt.xlabel("Temps")
    plt.ylabel("Temperature (C)")
    plt.title("Evolution de la temperature")
    plt.xticks(rotation=45)
    plt.tight_layout()
    plt.savefig(f"{OUTPUT_DIR}/temperature_evolution.png")
    plt.close()
    print("[GRAPH] temperature_evolution.png genere")

def plot_wind_evolution(df):
    """Graphique de l'evolution du vent"""
    wind_data = df.select("event_time", "windspeed") \
        .orderBy("event_time") \
        .toPandas()

    plt.figure(figsize=(12, 6))
    plt.plot(wind_data["event_time"], wind_data["windspeed"], 'g-')
    plt.xlabel("Temps")
    plt.ylabel("Vitesse du vent (m/s)")
    plt.title("Evolution de la vitesse du vent")
    plt.xticks(rotation=45)
    plt.tight_layout()
    plt.savefig(f"{OUTPUT_DIR}/wind_evolution.png")
    plt.close()
    print("[GRAPH] wind_evolution.png genere")

def plot_alerts_by_level(df):
    """Histogramme des alertes par niveau"""
    # Alertes vent
    wind_alerts = df.groupBy("wind_alert_level").count().toPandas()
    heat_alerts = df.groupBy("heat_alert_level").count().toPandas()

    fig, axes = plt.subplots(1, 2, figsize=(14, 5))

    # Alertes vent
    axes[0].bar(wind_alerts["wind_alert_level"], wind_alerts["count"], color='skyblue')
    axes[0].set_xlabel("Niveau d'alerte")
    axes[0].set_ylabel("Nombre")
    axes[0].set_title("Alertes Vent par niveau")

    # Alertes chaleur
    axes[1].bar(heat_alerts["heat_alert_level"], heat_alerts["count"], color='coral')
    axes[1].set_xlabel("Niveau d'alerte")
    axes[1].set_ylabel("Nombre")
    axes[1].set_title("Alertes Chaleur par niveau")

    plt.tight_layout()
    plt.savefig(f"{OUTPUT_DIR}/alerts_by_level.png")
    plt.close()
    print("[GRAPH] alerts_by_level.png genere")

def compute_stats_by_country(df):
    """Statistiques agregees par pays"""
    stats = df.groupBy("country").agg(
        count("*").alias("total_mesures"),
        avg("temperature").alias("temp_moyenne"),
        min("temperature").alias("temp_min"),
        max("temperature").alias("temp_max"),
        avg("windspeed").alias("vent_moyen")
    )

    print("\n=== Statistiques par pays ===")
    stats.show(truncate=False)
    return stats

def run():
    """Point d'entree principal"""
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    spark = init_spark()
    spark.sparkContext.setLogLevel("WARN")

    print("Chargement des donnees HDFS...")
    weather_df = load_weather_data(spark)

    if weather_df is None or weather_df.count() == 0:
        print("Aucune donnee trouvee dans HDFS")
        spark.stop()
        return

    print(f"Donnees chargees: {weather_df.count()} enregistrements")

    # Generation des visualisations
    plot_temperature_evolution(weather_df)
    plot_wind_evolution(weather_df)
    plot_alerts_by_level(weather_df)
    compute_stats_by_country(weather_df)

    print(f"\nGraphiques generes dans: {OUTPUT_DIR}")
    spark.stop()

if __name__ == "__main__":
    run()
