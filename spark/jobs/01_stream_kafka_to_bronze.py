"""Structured Streaming : topic Kafka « offres » -> zone Bronze du Data Lake (MinIO).

Les messages sont stockés BRUTS (JSON non modifié dans la colonne raw_value) avec leurs
métadonnées Kafka (partition, offset, horodatage). Aucun nettoyage ici : c'est le rôle de Silver.

Usage :
  01_stream_kafka_to_bronze.py          # flux continu (service spark-streaming)
  01_stream_kafka_to_bronze.py --once   # traite le retard puis s'arrête (availableNow)
"""
import argparse

from pyspark.sql import functions as F

from common import BRONZE_PATH, CHECKPOINT_PATH, KAFKA_BOOTSTRAP, KAFKA_TOPIC, get_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="trigger availableNow puis arrêt")
    parser.add_argument("--interval", default="30 seconds", help="intervalle des micro-batchs")
    args = parser.parse_args()

    spark = get_spark("adia11-kafka-to-bronze", hudi=False)

    # Lecture du topic comme une table infinie (Structured Streaming).
    #   startingOffsets=earliest : utilisé seulement au premier démarrage ; ensuite, le checkpoint décide
    #   maxOffsetsPerTrigger     : limite la taille d'un micro-batch quand il y a du retard à rattraper
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 5000)
        .load()
    )

    # Le JSON reste brut : une erreur de nettoyage se corrige en recalculant Silver depuis Bronze.
    # Partition et offset Kafka sont gardés pour retrouver l'origine de chaque ligne.
    bronze = (
        raw.select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
        )
        .withColumn("ingest_date", F.to_date("ingested_at"))
    )

    # Le checkpoint mémorise les offsets traités : après un arrêt, le job reprend où il s'était arrêté.
    writer = (
        bronze.writeStream.format("parquet")
        .option("path", BRONZE_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .partitionBy("ingest_date")
        .outputMode("append")
    )
    writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime=args.interval)

    query = writer.start()
    print(f"[bronze] streaming démarré -> {BRONZE_PATH}", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
