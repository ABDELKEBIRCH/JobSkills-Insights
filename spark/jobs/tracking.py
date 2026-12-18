"""Suivi des expériences MLflow pour le clustering des métiers (Word2Vec + KMeans).

Principe : ce module ne change PAS l'entraînement (``ml_pipeline.run_clustering`` reste intact).
Il lit le résultat de l'entraînement (métriques, résumé, modèles) et l'enregistre dans MLflow :

  * paramètres   : taille des vecteurs Word2Vec, minCount, nombre d'itérations, graine, k retenu...
  * métriques    : coefficient de silhouette pour chaque k testé + silhouette du k retenu
  * artefacts    : cluster_metrics.csv, cluster_summary.csv et les modèles Spark (Word2Vec + KMeans)
  * sous-runs    : un run « enfant » par valeur de k testée, pour les comparer dans l'interface MLflow

Enrichissements du suivi (toujours optionnels et non bloquants) :
  * tags de contexte : dataset_source, spark_master, git_commit (si fournis par l'environnement)
  * métriques d'équilibre des clusters : taille de chaque cluster, part du plus gros / du plus petit,
    rapport petit/gros (cluster_balance)
  * duree_s : durée de l'entraînement, si le job appelant la fournit
  * artefact silhouette_par_k.png : courbe silhouette = f(k) (ignoré si matplotlib est absent)

Le suivi est OPTIONNEL et ne bloque jamais le pipeline :
  * si la variable d'environnement MLFLOW_TRACKING_URI est absente, on ne fait rien ;
  * si MLflow n'est pas installé ou si le serveur est injoignable, on affiche un avertissement et
    on continue (le job Spark et le DAG Airflow ne doivent pas échouer à cause du suivi).

Variables d'environnement :
  MLFLOW_TRACKING_URI      adresse du serveur MLflow (ex. http://mlflow:5000, ou file:./mlruns en local)
  MLFLOW_EXPERIMENT_NAME   nom de l'expérience (défaut : adia11-job-clusters)
  DATASET_SOURCE           (optionnel) origine des données : generator, kaggle...  -> tag dataset_source
  SPARK_MASTER             (optionnel) maître Spark utilisé                         -> tag spark_master
  GIT_COMMIT               (optionnel) commit du code entraîné                      -> tag git_commit
"""
from __future__ import annotations

import csv
import os
import tempfile
from pathlib import Path

DEFAULT_EXPERIMENT = "adia11-job-clusters"


def tracking_enabled() -> bool:
    """Vrai si un serveur (ou dossier) MLflow est configuré par variable d'environnement."""
    return bool(os.getenv("MLFLOW_TRACKING_URI"))


def _write_csv(path: Path, header: list[str], rows: list[tuple]) -> Path:
    """Écrit une petite table (liste de tuples) dans un fichier CSV et renvoie son chemin."""
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)  # première ligne : noms des colonnes
        writer.writerows(rows)   # lignes suivantes : les valeurs
    return path


def _model_params(result: dict) -> dict:
    """Relit les hyperparamètres RÉELS des modèles entraînés (pas de valeurs recopiées à la main).

    * Word2Vec est la 3e étape (index 2) du pipeline de préparation : Tokenizer, StopWords, Word2Vec, Normalizer.
    * ``getOrDefault`` renvoie la valeur utilisée pendant l'entraînement pour un paramètre donné.
    """
    w2v = result["prep_model"].stages[2]
    km = result["kmeans_model"]
    return {
        "w2v_vector_size": w2v.getOrDefault("vectorSize"),  # dimension du vecteur de chaque mot
        "w2v_min_count": w2v.getOrDefault("minCount"),      # un mot doit apparaître au moins N fois
        "w2v_max_iter": w2v.getOrDefault("maxIter"),        # nombre de passes d'apprentissage
        "w2v_seed": w2v.getOrDefault("seed"),               # graine aléatoire (reproductibilité)
        "kmeans_distance": km.getOrDefault("distanceMeasure"),
        "kmeans_max_iter": km.getOrDefault("maxIter"),
        "kmeans_seed": km.getOrDefault("seed"),
        "k_retenu": result["best_k"],
    }


def _run_tags() -> dict[str, str]:
    """Étiquettes de contexte du run, lues dans l'environnement (jamais de valeur inventée).

    Elles servent à filtrer les runs dans l'interface MLflow (ex. tags.dataset_source = 'kaggle').
    """
    tags = {
        "dataset_source": os.getenv("DATASET_SOURCE", "non_precise"),
        "spark_master": os.getenv("SPARK_MASTER", "local[2]"),
    }
    commit = os.getenv("GIT_COMMIT")
    if commit:
        tags["git_commit"] = commit[:12]  # 12 caractères suffisent à identifier un commit
    return tags


def _cluster_balance(summary_rows: list[tuple]) -> dict[str, float]:
    """Mesure l'équilibre des clusters à partir de leurs tailles (nb d'offres par cluster).

    * cluster_<c>_nb_offres : taille de chaque cluster
    * cluster_max_pct / cluster_min_pct : part (en %) du plus gros et du plus petit cluster
    * cluster_balance : plus petit / plus gros (1 = clusters égaux, proche de 0 = un cluster domine)
    """
    sizes = {row[0]: row[1] for row in summary_rows if row[1] is not None}
    if not sizes:
        return {}
    total = float(sum(sizes.values()))
    biggest, smallest = float(max(sizes.values())), float(min(sizes.values()))
    metrics = {f"cluster_{cluster}_nb_offres": float(size) for cluster, size in sizes.items()}
    if total > 0 and biggest > 0:
        metrics["cluster_max_pct"] = 100.0 * biggest / total
        metrics["cluster_min_pct"] = 100.0 * smallest / total
        metrics["cluster_balance"] = smallest / biggest
    return metrics


def _plot_silhouette(path: Path, metrics_rows: list[tuple]) -> Path | None:
    """Dessine la courbe silhouette = f(k) et l'enregistre en PNG. Renvoie None si impossible.

    matplotlib n'est pas obligatoire : sans lui (ou en cas d'erreur de dessin), on saute simplement
    ce graphique, car il ne doit jamais empêcher l'enregistrement du reste du run.
    """
    try:
        import matplotlib

        matplotlib.use("Agg")  # pas d'écran dans un conteneur : on dessine directement dans un fichier
        import matplotlib.pyplot as plt

        ks = [row[0] for row in metrics_rows]
        scores = [row[1] for row in metrics_rows]
        fig, ax = plt.subplots(figsize=(6, 3.5))
        ax.plot(ks, scores, marker="o")
        for k, score, retained in metrics_rows:
            if retained:  # on entoure le k retenu
                ax.scatter([k], [score], s=160, facecolors="none", edgecolors="red", label=f"k retenu = {k}")
        ax.set_xlabel("k (nombre de clusters)")
        ax.set_ylabel("coefficient de silhouette")
        ax.set_title("Choix de k par silhouette")
        ax.grid(alpha=0.3)
        ax.legend()
        fig.tight_layout()
        fig.savefig(path, dpi=120)
        plt.close(fig)
        return path
    except Exception:  # noqa: BLE001 - graphique facultatif
        return None


def log_clustering_run(result: dict, model_locations: dict | None = None, log_models: bool = True,
                       run_name: str | None = None, duration_s: float | None = None) -> str | None:
    """Enregistre un entraînement de clustering dans MLflow. Renvoie l'identifiant du run, ou None.

    ``result`` est le dictionnaire renvoyé par ``ml_pipeline.run_clustering``.
    ``model_locations`` : emplacements des modèles déjà sauvegardés (ex. MinIO), notés en tags.
    ``log_models``     : si vrai, sauvegarde aussi les modèles en local puis les joint comme artefacts.
    ``duration_s``     : durée de l'entraînement en secondes (optionnelle), enregistrée en métrique ``duree_s``.
    """
    if not tracking_enabled():
        print("[mlflow] MLFLOW_TRACKING_URI non défini : suivi des expériences désactivé", flush=True)
        return None
    try:
        # Évite des minutes d'attente si le serveur est arrêté : peu de tentatives, délai court.
        os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "2")
        os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "20")
        import mlflow

        mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
        mlflow.set_experiment(os.getenv("MLFLOW_EXPERIMENT_NAME", DEFAULT_EXPERIMENT))

        # .collect() ramène les petites tables Spark (quelques lignes) en listes Python
        metrics_rows = [(r["k"], float(r["silhouette"]), bool(r["retenu"])) for r in result["metrics"].collect()]
        summary_rows = [(r["cluster"], r["nb_offres"], r["categorie_dominante"], r["top_competences"])
                        for r in result["summary"].orderBy("cluster").collect()]
        n_offers = sum(row[1] for row in summary_rows)  # total d'offres = somme des tailles de cluster

        with mlflow.start_run(run_name=run_name or "clustering-w2v-kmeans") as run:
            mlflow.log_params(_model_params(result))
            mlflow.log_param("k_candidats", ",".join(str(k) for k, _s, _r in metrics_rows))
            mlflow.log_metric("silhouette", float(result["silhouette"]))  # qualité du meilleur modèle
            mlflow.log_metric("best_k", float(result["best_k"]))
            mlflow.log_metric("n_offres", float(n_offers))
            mlflow.set_tags(_run_tags())  # contexte : source des données, maître Spark, commit
            for name, value in _cluster_balance(summary_rows).items():  # équilibre des clusters
                mlflow.log_metric(name, value)
            if duration_s is not None:
                mlflow.log_metric("duree_s", float(duration_s))

            # Un sous-run par k testé : l'interface MLflow permet ensuite de les comparer côte à côte.
            for k, score, retained in metrics_rows:
                with mlflow.start_run(run_name=f"kmeans_k{k}", nested=True):
                    mlflow.log_param("k", k)
                    mlflow.log_metric("silhouette", score)
                    mlflow.set_tag("retenu", str(retained))
                mlflow.log_metric("silhouette_par_k", score, step=k)  # courbe silhouette = f(k) du run parent

            with tempfile.TemporaryDirectory() as tmp:
                tmp_dir = Path(tmp)
                mlflow.log_artifact(str(_write_csv(tmp_dir / "cluster_metrics.csv",
                                                   ["k", "silhouette", "retenu"], metrics_rows)))
                mlflow.log_artifact(str(_write_csv(
                    tmp_dir / "cluster_summary.csv",
                    ["cluster", "nb_offres", "categorie_dominante", "top_competences"], summary_rows)))
                plot = _plot_silhouette(tmp_dir / "silhouette_par_k.png", metrics_rows)
                if plot is not None:
                    mlflow.log_artifact(str(plot))  # courbe silhouette = f(k), visible dans l'onglet Artifacts
                if log_models:
                    # Sauvegarde locale éphémère (file://) puis envoi vers le magasin d'artefacts MLflow.
                    result["prep_model"].write().overwrite().save(f"file://{tmp_dir}/w2v_pipeline")
                    result["kmeans_model"].write().overwrite().save(f"file://{tmp_dir}/kmeans")
                    mlflow.log_artifacts(str(tmp_dir / "w2v_pipeline"), artifact_path="models/w2v_pipeline")
                    mlflow.log_artifacts(str(tmp_dir / "kmeans"), artifact_path="models/kmeans")

            for name, location in (model_locations or {}).items():
                mlflow.set_tag(f"model_location_{name}", location)  # où vivent les modèles « officiels »
            print(f"[mlflow] run {run.info.run_id} enregistré ({os.environ['MLFLOW_TRACKING_URI']})", flush=True)
            return run.info.run_id
    except Exception as exc:  # noqa: BLE001 - le suivi ne doit jamais faire échouer le pipeline
        print(f"[mlflow] suivi ignoré ({type(exc).__name__}: {exc})", flush=True)
        return None
