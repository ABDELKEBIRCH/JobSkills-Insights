"""MLlib : regroupement des métiers (Word2Vec + KMeans) à partir de la zone Silver.

Sorties : tables Hudi gold/job_clusters et gold/cluster_summary, métriques (silhouette par k),
modèles sauvegardés dans MinIO (models/), copies Parquet pour le tableau de bord et, si
MLFLOW_TRACKING_URI est défini, un run MLflow (paramètres, métriques, artefacts).
"""
import time

from common import (GOLD_PATHS, MODELS_PATH, SILVER_PATH, export_parquet, get_spark, read_hudi, write_hudi)
from ml_pipeline import run_clustering
from pyspark.sql import functions as F
from tracking import log_clustering_run


def main() -> None:
    spark = get_spark("adia11-ml-clusters")
    silver = read_hudi(spark, SILVER_PATH)
    started = time.monotonic()  # chronomètre : durée de l'entraînement, envoyée à MLflow (métrique duree_s)
    result = run_clustering(silver)
    training_seconds = time.monotonic() - started
    print(f"[ml] k retenu = {result['best_k']} (silhouette = {result['silhouette']:.3f})", flush=True)

    stamp = F.current_timestamp()
    clusters = result["assigned"].withColumn("computed_at", stamp)
    summary = result["summary"].withColumn("computed_at", stamp)

    write_hudi(clusters, GOLD_PATHS["job_clusters"], table="gold_job_clusters", key="job_id",
               precombine="computed_at")
    write_hudi(summary, GOLD_PATHS["cluster_summary"], table="gold_cluster_summary", key="cluster",
               precombine="computed_at")

    export_parquet(clusters.drop("computed_at"), "job_clusters")
    export_parquet(summary.drop("computed_at"), "cluster_summary")
    export_parquet(result["metrics"], "cluster_metrics")

    result["prep_model"].write().overwrite().save(f"{MODELS_PATH}/w2v_pipeline")
    result["kmeans_model"].write().overwrite().save(f"{MODELS_PATH}/kmeans")
    print("[ml] modèles sauvegardés dans MinIO", flush=True)

    # Suivi des expériences MLflow (optionnel : sans MLFLOW_TRACKING_URI ou si le serveur est arrêté,
    # on continue sans erreur). Voir tracking.py.
    log_clustering_run(result, model_locations={"w2v_pipeline": f"{MODELS_PATH}/w2v_pipeline",
                                                "kmeans": f"{MODELS_PATH}/kmeans"},
                       duration_s=training_seconds)


if __name__ == "__main__":
    main()
