#!/usr/bin/env python3
"""
Exercice 5 : Agregats en temps reel avec fenetres glissantes
Calcul de metriques sur le flux weather_transformed
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, min, max, count, sum, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

# Configuration
KAFKA_SERVER = "kafka:9092"
SOURCE_TOPIC = "weather_transformed"
WINDOW_DURATION = "5 minutes"
SLIDE_DURATION = "1 minute"

def create_spark():
    """Initialise la session Spark avec les packages Kafka"""
    return SparkSession.builder \
        .appName("MeteoAggregation") \
        .master("local[*]") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
        ) \
        .getOrCreate()

def define_schema():
    """Schema des donnees transformees"""
    return StructType([
        StructField("latitude", StringType()),
        StructField("longitude", StringType()),
        StructField("temperature", DoubleType()),
        StructField("windspeed", DoubleType()),
        StructField("winddirection", DoubleType()),
        StructField("time", StringType()),
        StructField("event_time", TimestampType()),
        StructField("wind_alert_level", StringType()),
        StructField("heat_alert_level", StringType())
    ])

def run():
    """Execution du job d'agregation"""
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    schema = define_schema()

    # Lecture depuis Kafka
    kafka_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVER) \
        .option("subscribe", SOURCE_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    # Parsing des messages JSON
    weather_data = kafka_stream \
        .selectExpr("CAST(value AS STRING) as json_data") \
        .select(from_json(col("json_data"), schema).alias("data")) \
        .select("data.*")

    # Agregats par fenetre glissante
    windowed_stats = weather_data \
        .withWatermark("event_time", "2 minutes") \
        .groupBy(window(col("event_time"), WINDOW_DURATION, SLIDE_DURATION)) \
        .agg(
            # Statistiques de temperature
            avg("temperature").alias("temp_moyenne"),
            min("temperature").alias("temp_min"),
            max("temperature").alias("temp_max"),

            # Statistiques de vent
            avg("windspeed").alias("vent_moyen"),

            # Comptage des alertes
            sum(when(col("wind_alert_level").isin("level_1", "level_2"), 1).otherwise(0))
                .alias("alertes_vent"),
            sum(when(col("heat_alert_level").isin("level_1", "level_2"), 1).otherwise(0))
                .alias("alertes_chaleur"),

            # Total de mesures
            count("*").alias("nb_mesures")
        )

    # Affichage console pour debug
    query = windowed_stats.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    print(f"Agregation demarree sur {SOURCE_TOPIC}")
    print(f"Fenetre: {WINDOW_DURATION}, Glissement: {SLIDE_DURATION}")

    query.awaitTermination()

if __name__ == "__main__":
    run()
