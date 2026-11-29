"""Tests du suivi MLflow (spark/jobs/tracking.py), sans Docker ni serveur MLflow.

* Le suivi est testé contre un dossier local (« file: ») : même API que le serveur MLflow du Compose.
* On vérifie aussi qu'une erreur MLflow ne fait JAMAIS échouer le pipeline.

Lancer :  pytest -q tests/test_tracking_mlflow.py
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark" / "jobs"))
sys.path.insert(0, str(ROOT / "tests"))

mlflow = pytest.importorskip("mlflow")  # test ignoré proprement si MLflow n'est pas installé

from pyspark.sql import SparkSession  # noqa: E402

from ml_pipeline import run_clustering  # noqa: E402
from test_pipeline_local import make_bronze  # noqa: E402  (réutilise le générateur de Bronze des tests existants)
from tracking import log_clustering_run, tracking_enabled  # noqa: E402
from transforms import SILVER_COLUMNS, clean_offers, dedupe_latest, parse_bronze, to_silver  # noqa: E402

K_CANDIDATES = (3, 4)  # deux valeurs seulement pour que le test reste rapide


@pytest.fixture(scope="module")
def spark_session():
    """Session Spark locale (getOrCreate réutilise celle des autres tests si elle existe)."""
    return (SparkSession.builder.master("local[2]").appName("adia11-tests-mlflow")
            .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())


@pytest.fixture(scope="module")
def clustering_result(spark_session):
    """Entraîne le vrai pipeline de clustering sur ~400 messages générés (silver -> run_clustering)."""
    bronze, _ = make_bronze(spark_session, n=400)
    valid, _rejected = parse_bronze(bronze)
    clean = clean_offers(valid)
    silver = dedupe_latest(to_silver(clean.filter("is_valid"))).select(*SILVER_COLUMNS)
    return run_clustering(silver, k_candidates=K_CANDIDATES)


def test_tracking_disabled_without_uri(monkeypatch, clustering_result):
    """Sans MLFLOW_TRACKING_URI : aucune action, aucune erreur, retour None."""
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    assert tracking_enabled() is False
    assert log_clustering_run(clustering_result) is None


def test_run_is_logged_with_params_metrics_artifacts(monkeypatch, tmp_path, clustering_result):
    """Un run parent (params, métriques, artefacts, modèles) + un sous-run par k testé."""
    store = tmp_path / "mlruns"
    monkeypatch.setenv("MLFLOW_TRACKING_URI", store.as_uri())
    monkeypatch.setenv("MLFLOW_EXPERIMENT_NAME", "test-adia11")

    run_id = log_clustering_run(clustering_result, model_locations={"kmeans": "s3a://datalake/models/kmeans"})
    assert run_id is not None

    client = mlflow.MlflowClient(store.as_uri())
    run = client.get_run(run_id)
    # hyperparamètres relus depuis les modèles entraînés
    assert run.data.params["w2v_vector_size"] == "32"
    assert run.data.params["kmeans_distance"] == "cosine"
    assert run.data.params["k_retenu"] == str(clustering_result["best_k"])
    # métriques
    assert run.data.metrics["silhouette"] == pytest.approx(clustering_result["silhouette"])
    assert run.data.metrics["n_offres"] > 0
    assert run.data.tags["model_location_kmeans"] == "s3a://datalake/models/kmeans"
    # artefacts : deux CSV + les deux modèles Spark
    top = {a.path for a in client.list_artifacts(run_id)}
    assert {"cluster_metrics.csv", "cluster_summary.csv", "models"} <= top
    models = {a.path for a in client.list_artifacts(run_id, "models")}
    assert models == {"models/kmeans", "models/w2v_pipeline"}
    # un sous-run par k testé
    children = client.search_runs([run.info.experiment_id],
                                  filter_string=f"tags.mlflow.parentRunId = '{run_id}'")
    assert sorted(int(c.data.params["k"]) for c in children) == sorted(K_CANDIDATES)


def test_tracking_error_never_breaks_pipeline(monkeypatch, clustering_result):
    """Serveur injoignable : on logue un avertissement, on renvoie None, et ça ne dure pas des minutes."""
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:9")  # port 9 : rien n'écoute
    started = time.time()
    assert log_clustering_run(clustering_result, log_models=False) is None
    assert time.time() - started < 90
