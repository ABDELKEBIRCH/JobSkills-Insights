"""Bronze -> Silver (table Hudi) : parsing, nettoyage, extraction des compétences, dédoublonnage, upsert.

* Les messages JSON illisibles et les offres invalides vont en quarantaine (silver/offres_rejets).
* Une seule version par job_id est conservée (la plus récente) puis écrite par UPSERT dans Hudi :
  rejouer le job ne crée donc jamais de doublons (traitement idempotent).

Usage : 02_bronze_to_silver_hudi.py [--since AAAA-MM-JJ]   (filtre sur la date d'ingestion Bronze)
"""
import argparse

from pyspark.sql import functions as F

from common import BRONZE_PATH, REJECTS_PATH, SILVER_PATH, get_spark, write_hudi
from transforms import SILVER_COLUMNS, clean_offers, dedupe_latest, invalid_rows, parse_bronze, to_silver


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--since", help="ne relire que les partitions Bronze ingérées à partir de cette date")
    args = parser.parse_args()

    spark = get_spark("adia11-bronze-to-silver")
    bronze = spark.read.parquet(BRONZE_PATH)
    if args.since:
        bronze = bronze.filter(F.col("ingest_date") >= F.lit(args.since).cast("date"))

    valid, rejected_json = parse_bronze(bronze)
    # cache() : ce DataFrame sert deux fois (offres valides et rejets), on évite de le recalculer.
    clean = clean_offers(valid).cache()

    silver = dedupe_latest(to_silver(clean.filter("is_valid"))).select(*SILVER_COLUMNS).cache()
    rejects = rejected_json.unionByName(invalid_rows(clean)).cache()

    # Les count() sont les premières actions : jusqu'ici, Spark a seulement construit le plan (lazy evaluation).
    n_bronze, n_valid, n_silver, n_rejects = bronze.count(), valid.count(), silver.count(), rejects.count()
    print(f"[silver] bronze={n_bronze} parsés={n_valid} offres_uniques={n_silver} rejets={n_rejects}", flush=True)

    write_hudi(silver, SILVER_PATH, table="silver_offres", key="job_id",
               precombine="updated_at", partition="posted_month",
               global_index=True)  # même job_id dans un autre mois => la ligne est déplacée, pas dupliquée
    rejects.coalesce(1).write.mode("overwrite").parquet(REJECTS_PATH)
    print(f"[silver] table Hudi mise à jour : {SILVER_PATH}", flush=True)


if __name__ == "__main__":
    main()