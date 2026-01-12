#!/usr/bin/env python3
"""
Exercice 4 : Transformation des donnees meteo et detection d'alertes
Traitement en temps reel avec Spark Structured Streaming
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when, to_timestamp, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Configuration
KAFKA_SERVER = "kafka:9092"
INPUT_TOPIC = "weather_stream"
OUTPUT_TOPIC = "weather_transformed"
CHECKPOINT_DIR = "/tmp/weather_transform_checkpoint"

def init_spark_session():
    """Cree et configure la session Spark"""
    return SparkSession.builder \
        .appName("MeteoTransformer") \
        .master("local[*]") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.spark:spark-streaming-kafka-0-10_2.12:3.5.0"
        ) \
        .getOrCreate()

def get_weather_schema():
    """Definit le schema des donnees meteo entrantes"""
    return StructType([
        StructField("latitude", StringType()),
        StructField("longitude", StringType()),
        StructField("temperature", DoubleType()),
        StructField("windspeed", DoubleType()),
        StructField("winddirection", DoubleType()),
        StructField("time", StringType())
    ])

def calculate_wind_alert(windspeed_col):
    """Determine le niveau d'alerte vent"""
    return when(windspeed_col < 10, lit("level_0")) \
        .when((windspeed_col >= 10) & (windspeed_col < 20), lit("level_1")) \
        .otherwise(lit("level_2"))

def calculate_heat_alert(temp_col):
    """Determine le niveau d'alerte chaleur"""
    return when(temp_col < 25, lit("level_0")) \
        .when((temp_col >= 25) & (temp_col < 35), lit("level_1")) \
        .otherwise(lit("level_2"))

def run():
    """Point d'entree principal"""
    spark = init_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    schema = get_weather_schema()

    # Lecture du flux Kafka
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVER) \
        .option("subscribe", INPUT_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    # Parsing JSON
    parsed_df = raw_stream \
        .selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("weather")) \
        .select("weather.*")

    # Application des transformations et alertes
    enriched_df = parsed_df \
        .withColumn("event_time", to_timestamp(col("time"))) \
        .withColumn("wind_alert_level", calculate_wind_alert(col("windspeed"))) \
        .withColumn("heat_alert_level", calculate_heat_alert(col("temperature")))

    # Ecriture vers Kafka
    output_stream = enriched_df.selectExpr("to_json(struct(*)) AS value")

    query = output_stream.writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVER) \
        .option("topic", OUTPUT_TOPIC) \
        .option("checkpointLocation", CHECKPOINT_DIR) \
        .start()

    print(f"Transformer actif: {INPUT_TOPIC} -> {OUTPUT_TOPIC}")
    query.awaitTermination()

if __name__ == "__main__":
    run()
