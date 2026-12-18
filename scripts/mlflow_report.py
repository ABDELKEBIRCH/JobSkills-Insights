"""Résumé en ligne de commande des entraînements enregistrés dans MLflow (expérience adia11-job-clusters).

Lit le serveur MLflow par son API (aucun accès à MinIO ni à Spark) et affiche :
  * les derniers runs : k retenu, silhouette, nombre d'offres, durée, équilibre des clusters, source des données ;
  * pour le dernier run : la silhouette de chaque k testé (les sous-runs), prête à recopier dans le rapport.

Utilisation (client MLflow requis : pip install mlflow-skinny) :
    python scripts/mlflow_report.py                          # serveur du Compose : http://localhost:5000
    python scripts/mlflow_report.py --uri file:./mlruns      # dossier local (notebook, tests)
    python scripts/mlflow_report.py --last 10 --csv rapport_mlflow.csv

Les colonnes duree_s, cluster_balance et dataset_source n'existent que pour les runs créés avec le
tracking.py enrichi : pour les anciens runs, elles s'affichent « - ».
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
from datetime import datetime

DEFAULT_URI = "http://localhost:5000"
DEFAULT_EXPERIMENT = "adia11-job-clusters"


def fmt(value, digits: int = 3) -> str:
    """Nombre arrondi, ou « - » si la valeur n'existe pas (ancien run)."""
    return "-" if value is None else f"{value:.{digits}f}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--uri", default=os.getenv("MLFLOW_TRACKING_URI", DEFAULT_URI), help="adresse MLflow")
    parser.add_argument("--experiment", default=os.getenv("MLFLOW_EXPERIMENT_NAME", DEFAULT_EXPERIMENT))
    parser.add_argument("--last", type=int, default=5, help="nombre de runs à afficher (défaut 5)")
    parser.add_argument("--csv", help="enregistre aussi le tableau des runs dans ce fichier CSV")
    args = parser.parse_args()

    try:
        import mlflow
    except ImportError:
        print("MLflow n'est pas installé : pip install mlflow-skinny", file=sys.stderr)
        return 1

    client = mlflow.MlflowClient(args.uri)
    try:
        experiment = client.get_experiment_by_name(args.experiment)
    except Exception as exc:  # serveur arrêté, mauvais port...
        print(f"Impossible de joindre MLflow ({args.uri}) : {type(exc).__name__}", file=sys.stderr)
        return 1
    if experiment is None:
        print(f"Expérience « {args.experiment} » introuvable : le DAG a-t-il atteint la tâche ml_job_clusters ?")
        return 1

    # Les runs parents seulement : les sous-runs (un par k) portent le tag mlflow.parentRunId.
    runs = [r for r in client.search_runs([experiment.experiment_id], order_by=["attribute.start_time DESC"],
                                          max_results=max(args.last * 20, 50))
            if "mlflow.parentRunId" not in r.data.tags][: args.last]
    if not runs:
        print("Aucun run enregistré pour l'instant.")
        return 0

    header = ["date", "run", "k_retenu", "silhouette", "n_offres", "duree_s", "cluster_balance", "dataset_source"]
    rows = []
    for r in runs:
        m, t = r.data.metrics, r.data.tags
        rows.append([datetime.fromtimestamp(r.info.start_time / 1000).strftime("%Y-%m-%d %H:%M"),
                     r.info.run_id[:8], r.data.params.get("k_retenu", "-"), fmt(m.get("silhouette")),
                     fmt(m.get("n_offres"), 0), fmt(m.get("duree_s"), 1), fmt(m.get("cluster_balance")),
                     t.get("dataset_source", "-")])

    widths = [max(len(str(x)) for x in col) for col in zip(header, *rows)]
    line = "  ".join(h.ljust(w) for h, w in zip(header, widths))
    print(f"\nExpérience « {args.experiment} » sur {args.uri}\n")
    print(line)
    print("-" * len(line))
    for row in rows:
        print("  ".join(str(x).ljust(w) for x, w in zip(row, widths)))

    latest = runs[0]
    children = client.search_runs([experiment.experiment_id],
                                  filter_string=f"tags.mlflow.parentRunId = '{latest.info.run_id}'")
    if children:
        print(f"\nSilhouette par k pour le run {latest.info.run_id[:8]} (le k retenu a la silhouette maximale) :\n")
        for c in sorted(children, key=lambda c: int(c.data.params["k"])):
            star = "  <- retenu" if c.data.tags.get("retenu") == "True" else ""
            print(f"  k = {c.data.params['k']:>2}   silhouette = {c.data.metrics['silhouette']:.3f}{star}")

    if args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(header)
            writer.writerows(rows)
        print(f"\nTableau enregistré dans {args.csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
