#!/usr/bin/env python3
"""
Exercice 13 : Detection d'anomalies climatiques (Batch vs Speed)
Compare les donnees temps reel aux profils historiques
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, when, lit, month, abs as spark_abs,
    current_timestamp, to_json, struct
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)
from hdfs import InsecureClient
import json
from datetime import datetime

# Configuration
KAFKA_SERVER = "kafka:9092"
INPUT_TOPIC = "weather_transformed"
OUTPUT_TOPIC = "weather_anomalies"
CHECKPOINT_DIR = "/tmp/anomaly_checkpoint"

HDFS_URL = "http://namenode:9870"
HDFS_USER = "root"
HDFS_BASE = "/hdfs-data"

# Seuils d'anomalie
TEMP_THRESHOLD = 5.0    # C d'ecart par rapport a la moyenne
WIND_STD_FACTOR = 2.0   # Nombre d'ecarts-types pour le vent

def create_spark():
    """Initialise Spark avec packages Kafka"""
    return SparkSession.builder \
        .appName("AnomalyDetector") \
        .master("local[*]") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
        ) \
        .getOrCreate()

def get_weather_schema():
    """Schema des donnees meteo transformees"""
    return StructType([
        StructField("latitude", StringType()),
        StructField("longitude", StringType()),
        StructField("temperature", DoubleType()),
        StructField("windspeed", DoubleType()),
        StructField("winddirection", DoubleType()),
        StructField("time", StringType()),
        StructField("event_time", TimestampType()),
        StructField("wind_alert_level", StringType()),
        StructField("heat_alert_level", StringType()),
        StructField("city", StringType()),
        StructField("country", StringType())
    ])

def load_seasonal_profiles(spark):
    """Charge les profils saisonniers depuis HDFS"""
    try:
        profiles_path = f"hdfs://namenode:9000{HDFS_BASE}/*/*/seasonal_profile_enriched/*/profile.json"
        profiles_df = spark.read.json(profiles_path)
        return profiles_df
    except Exception as e:
        print(f"[ERREUR] Chargement profils: {e}")
        return None

def build_reference_data(spark):
    """Construit une table de reference par ville/mois"""
    # Pour simplifier, on cree une reference statique
    # En production, on chargerait depuis HDFS

    schema = StructType([
        StructField("city", StringType()),
        StructField("country", StringType()),
        StructField("ref_month", DoubleType()),
        StructField("temp_mean", DoubleType()),
        StructField("temp_std", DoubleType()),
        StructField("wind_mean", DoubleType()),
        StructField("wind_std", DoubleType())
    ])

    # Exemple de donnees de reference (a remplacer par HDFS en production)
    ref_data = [
        ("Paris", "France", 1.0, 5.0, 3.0, 15.0, 5.0),
        ("Paris", "France", 7.0, 20.0, 4.0, 12.0, 4.0),
    ]

    return spark.createDataFrame(ref_data, schema)

def detect_anomalies(realtime_df, reference_df):
    """Detecte les anomalies par comparaison avec les references"""

    # Ajouter le mois courant aux donnees temps reel
    rt_with_month = realtime_df.withColumn(
        "current_month",
        month(col("event_time")).cast("double")
    )

    # Jointure avec les references
    joined = rt_with_month.join(
        reference_df,
        (rt_with_month.city == reference_df.city) &
        (rt_with_month.country == reference_df.country) &
        (rt_with_month.current_month == reference_df.ref_month),
        "left"
    )

    # Detection des anomalies de temperature
    temp_anomaly = spark_abs(col("temperature") - col("temp_mean")) > TEMP_THRESHOLD

    # Detection des anomalies de vent
    wind_anomaly = col("windspeed") > (col("wind_mean") + WIND_STD_FACTOR * col("wind_std"))

    # Enrichissement avec les flags d'anomalie
    result = joined \
        .withColumn("temp_anomaly", temp_anomaly) \
        .withColumn("wind_anomaly", wind_anomaly) \
        .withColumn(
            "is_anomaly",
            temp_anomaly | wind_anomaly
        ) \
        .withColumn(
            "anomaly_type",
            when(temp_anomaly & wind_anomaly, lit("temp_and_wind"))
            .when(temp_anomaly, lit("temperature"))
            .when(wind_anomaly, lit("wind"))
            .otherwise(lit("none"))
        ) \
        .withColumn("expected_temp", col("temp_mean")) \
        .withColumn("expected_wind", col("wind_mean"))

    return result

def run():
    """Point d'entree principal"""
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    schema = get_weather_schema()

    print("Chargement des donnees de reference...")
    reference = build_reference_data(spark)
    reference.cache()

    print("Demarrage du streaming...")

    # Lecture du flux Kafka
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVER) \
        .option("subscribe", INPUT_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    # Parsing JSON
    parsed = raw_stream \
        .selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    # Detection des anomalies
    with_anomalies = detect_anomalies(parsed, reference)

    # Filtrer seulement les anomalies
    anomalies_only = with_anomalies.filter(col("is_anomaly") == True)

    # Preparer le message de sortie
    output_df = anomalies_only.select(
        to_json(struct(
            col("city"),
            col("country"),
            col("event_time"),
            col("temperature").alias("observed_temp"),
            col("expected_temp"),
            col("windspeed").alias("observed_wind"),
            col("expected_wind"),
            col("anomaly_type")
        )).alias("value")
    )

    # Ecriture vers Kafka
    query = output_df.writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVER) \
        .option("topic", OUTPUT_TOPIC) \
        .option("checkpointLocation", CHECKPOINT_DIR) \
        .start()

    print(f"Detection d'anomalies active: {INPUT_TOPIC} -> {OUTPUT_TOPIC}")
    print(f"Seuil temperature: +/- {TEMP_THRESHOLD}C")
    print(f"Seuil vent: {WIND_STD_FACTOR} ecarts-types")

    query.awaitTermination()

if __name__ == "__main__":
    run()
