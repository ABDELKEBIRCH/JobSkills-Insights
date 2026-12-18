# MLflow dans le projet ADIA-11

MLflow garde la trace de chaque entraînement du clustering des métiers (Word2Vec + KMeans) : on peut
comparer les valeurs de k testées et justifier le choix du k retenu.

## 1. Qui fait quoi

| Élément | Fichier | Rôle |
|---|---|---|
| Serveur MLflow | `mlflow/Dockerfile` + service `mlflow` de `docker-compose.yml` | interface http://localhost:5000, base SQLite dans le volume `mlflow-data` |
| Enregistrement des runs | `spark/jobs/tracking.py` | lit le résultat du clustering et l'envoie à MLflow |
| Appel | `spark/jobs/04_ml_job_clusters.py` | tâche `ml_job_clusters` du DAG Airflow |
| Artefacts (CSV, modèles, graphique) | MinIO, `s3://datalake/mlflow/` | envoyés par le serveur (`--serve-artifacts`) |

Le suivi est **optionnel et non bloquant** : sans `MLFLOW_TRACKING_URI`, ou si le serveur est arrêté,
le job Spark se termine normalement et affiche seulement `[mlflow] suivi ignoré (...)`.

## 2. Variables d'environnement

| Variable | Rôle | Défaut |
|---|---|---|
| `MLFLOW_TRACKING_URI` | adresse du serveur (`http://mlflow:5000`) ou dossier local (`file:./mlruns`) | absente = suivi désactivé |
| `MLFLOW_EXPERIMENT_NAME` | nom de l'expérience | `adia11-job-clusters` |
| `DATASET_SOURCE` | origine des données (`generator`, `kaggle`...), enregistrée en tag | `non_precise` |
| `SPARK_MASTER` | maître Spark, enregistré en tag | `local[2]` |
| `GIT_COMMIT` | commit du code entraîné, enregistré en tag (12 premiers caractères) | absent = pas de tag |

## 3. Ce qui est enregistré

Un **run parent** par exécution de la tâche `ml_job_clusters`, et un **sous-run** par valeur de k testée
(5, 6, 8, 10, 12).

| Catégorie | Contenu |
|---|---|
| Paramètres | taille des vecteurs Word2Vec, `minCount`, itérations, graines, distance KMeans (cosinus), `k_retenu`, `k_candidats` |
| Métriques | `silhouette` (du k retenu), `best_k`, `n_offres`, `silhouette_par_k` (courbe), `duree_s` |
| Équilibre des clusters | `cluster_<c>_nb_offres`, `cluster_max_pct`, `cluster_min_pct`, `cluster_balance` |
| Tags | `dataset_source`, `spark_master`, `git_commit`, `model_location_*` |
| Artefacts | `cluster_metrics.csv`, `cluster_summary.csv`, `silhouette_par_k.png`, `models/w2v_pipeline`, `models/kmeans` |

## 4. Comment lire un run

- **Silhouette** : entre -1 et 1. Plus elle est proche de 1, mieux les offres d'un même cluster se
  ressemblent et se distinguent des autres. Le pipeline teste plusieurs k et **garde celui dont la
  silhouette est la plus élevée** : c'est le sous-run marqué `retenu = True`.
- **`cluster_balance`** : taille du plus petit cluster divisée par celle du plus gros. Proche de 1,
  les clusters sont équilibrés ; proche de 0, un cluster domine et le découpage est moins utile.
- **`duree_s`** : durée de l'entraînement, pour comparer deux exécutions.
- **Onglet Artifacts** : `silhouette_par_k.png` montre la courbe avec le k retenu entouré.
- **Comparer les k** : dans l'expérience, cocher les sous-runs `kmeans_k5`, `kmeans_k6`... puis **Compare**.

Même chose en ligne de commande : `python scripts/mlflow_report.py`.

## 5. Vérifier que ça marche (de bout en bout)

1. `docker compose up -d --build`, puis `docker compose ps` : `mlflow` doit être « healthy ».
2. Airflow (http://localhost:8080) : déclencher `adia11_weekly_trends` et attendre `ml_job_clusters` au vert.
3. http://localhost:5000 : expérience `adia11-job-clusters`, un run parent et un sous-run par k.
4. MinIO (http://localhost:9001) : bucket `datalake`, dossier `mlflow/`, avec les artefacts.

## 6. Démonstration « le suivi ne bloque jamais le pipeline »

```powershell
docker compose stop mlflow
# Airflow : relancer la tâche ml_job_clusters -> elle réussit, avec la ligne « [mlflow] suivi ignoré (...) »
docker compose start mlflow
```

## 7. Sans Docker

```powershell
$env:MLFLOW_TRACKING_URI = "file:./mlruns"
# lancer le notebook ou les tests, puis :
.\scripts\mlflow_local.ps1        # interface sur http://localhost:5001
```

## 8. Pannes connues

- Le service `mlflow` ne démarre pas : MLflow 2.16.2 est incompatible avec SQLAlchemy ≥ 2.1, d'où la
  version épinglée à 2.0.36 dans `mlflow/Dockerfile`. Regarder `docker compose logs mlflow`.
- Aucun run visible : la tâche `ml_job_clusters` n'a pas encore tourné, ou son journal contient
  `suivi ignoré`.
- Voir aussi `docs/depannage.md`.
