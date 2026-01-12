#!/usr/bin/env python3
"""
Exercice 10 : Detection des records climatiques locaux
Analyse HDFS pour identifier les extremes sur une decennie
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max, min, sum, first, desc, asc
from pyspark.sql.window import Window
from kafka import KafkaProducer
from hdfs import InsecureClient
import json

# Configuration
HDFS_INPUT = "hdfs://namenode:9000/hdfs-data/*/*/weather_history_raw.json"
KAFKA_BROKER = "kafka:9092"
OUTPUT_TOPIC = "weather_records"
HDFS_URL = "http://namenode:9870"
HDFS_USER = "root"
HDFS_BASE = "/hdfs-data"

def create_spark_session():
    """Initialise Spark"""
    return SparkSession.builder \
        .appName("ClimateRecordsDetector") \
        .master("local[*]") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
        .getOrCreate()

def load_historical_data(spark):
    """Charge les donnees historiques depuis HDFS"""
    return spark.read.json(HDFS_INPUT)

def find_hottest_day(df):
    """Trouve le jour le plus chaud"""
    return df.orderBy(desc("temp_max")).first()

def find_coldest_day(df):
    """Trouve le jour le plus froid"""
    return df.orderBy(asc("temp_min")).first()

def find_strongest_wind(df):
    """Trouve la rafale de vent la plus forte"""
    return df.orderBy(desc("wind_max")).first()

def find_rainiest_period(df):
    """Trouve la periode la plus pluvieuse (mois)"""
    from pyspark.sql.functions import month, year, sum as spark_sum

    monthly = df.withColumn("month", month(col("date"))) \
                .withColumn("year", year(col("date"))) \
                .groupBy("year", "month", "city", "country") \
                .agg(spark_sum("precipitation").alias("total_precip"))

    return monthly.orderBy(desc("total_precip")).first()

def build_records_message(city, country, hottest, coldest, wind, rain):
    """Construit le message de records"""
    return {
        "city": city,
        "country": country,
        "records": {
            "hottest_day": {
                "date": hottest["date"] if hottest else None,
                "temperature": hottest["temp_max"] if hottest else None
            },
            "coldest_day": {
                "date": coldest["date"] if coldest else None,
                "temperature": coldest["temp_min"] if coldest else None
            },
            "strongest_wind": {
                "date": wind["date"] if wind else None,
                "wind_speed": wind["wind_max"] if wind else None
            },
            "rainiest_month": {
                "year": rain["year"] if rain else None,
                "month": rain["month"] if rain else None,
                "precipitation": rain["total_precip"] if rain else None
            }
        }
    }

def init_kafka_producer():
    """Cree le producteur Kafka"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda x: json.dumps(x).encode("utf-8")
    )

def save_records_to_hdfs(records, country, city):
    """Sauvegarde les records dans HDFS"""
    hdfs = InsecureClient(HDFS_URL, user=HDFS_USER)
    hdfs_path = f"{HDFS_BASE}/{country}/{city}/weather_records.json"

    local_tmp = "/tmp/weather_records.json"
    with open(local_tmp, "w") as f:
        json.dump(records, f, indent=2)

    hdfs.makedirs(f"{HDFS_BASE}/{country}/{city}")
    hdfs.upload(hdfs_path, local_tmp, overwrite=True)
    print(f"[HDFS] Records sauvegardes: {hdfs_path}")

def run():
    """Point d'entree principal"""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("Chargement des donnees historiques...")
    df = load_historical_data(spark)

    if df.count() == 0:
        print("Aucune donnee historique trouvee")
        spark.stop()
        return

    # Grouper par ville
    cities = df.select("city", "country").distinct().collect()

    producer = init_kafka_producer()

    for row in cities:
        city = row["city"]
        country = row["country"]
        print(f"\nAnalyse: {city}, {country}")

        city_df = df.filter((col("city") == city) & (col("country") == country))

        # Detection des records
        hottest = find_hottest_day(city_df)
        coldest = find_coldest_day(city_df)
        wind = find_strongest_wind(city_df)
        rain = find_rainiest_period(city_df)

        # Construction du message
        records_msg = build_records_message(city, country, hottest, coldest, wind, rain)

        print(f"  Jour le plus chaud: {hottest['date']} ({hottest['temp_max']}C)")
        print(f"  Jour le plus froid: {coldest['date']} ({coldest['temp_min']}C)")
        print(f"  Vent max: {wind['date']} ({wind['wind_max']} m/s)")

        # Envoi Kafka
        producer.send(OUTPUT_TOPIC, records_msg)

        # Sauvegarde HDFS
        save_records_to_hdfs(records_msg, country, city)

    producer.flush()
    producer.close()
    spark.stop()

    print("\nDetection des records terminee")

if __name__ == "__main__":
    run()
