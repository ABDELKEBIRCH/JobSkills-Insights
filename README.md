# ADIA-11 — Analyse des offres d'emploi et des compétences

Projet Big Data (Master d'Excellence ADIA) : chaîne complète **sources → Kafka → Data Lake (Bronze) → Lakehouse Hudi (Silver / Gold) → Spark → Airflow → tableau de bord**, lancée par un seul `docker-compose.yml`.

![Architecture](docs/architecture.png)

## Lancement (une commande)

Prérequis : Docker + Docker Compose, ~6 Go de RAM libres (+ environ 0,5 Go pour MLflow), accès Internet au premier lancement (images et jars Spark).

```bash
docker compose up -d --build
```

| Service | URL | Identifiants |
|---|---|---|
| Tableau de bord Streamlit | http://localhost:8501 | – |
| Airflow | http://localhost:8080 | admin / admin |
| Kafka UI (topics, messages) | http://localhost:8082 | – |
| Console MinIO (Data Lake) | http://localhost:9001 | minioadmin / minioadmin |
| Spark UI du streaming | http://localhost:4040 | – |
| MLflow (suivi des expériences ML) | http://localhost:5000 | – |

### Déroulé de la démonstration
1. `docker compose up -d --build` puis `docker compose ps` : tous les services démarrent (le premier lancement télécharge les jars Hudi/S3A/Kafka, ~5 min).
2. **Kafka UI** → topic `offres` : les messages arrivent (rejeu du CSV Kaggle à 100 msg/s).
3. **Console MinIO** → bucket `datalake` (créé automatiquement par le premier job Spark) → `bronze/offres/` : fichiers Parquet contenant le JSON brut.
4. **Airflow** → DAG `adia11_weekly_trends` → *Trigger DAG* : suivre les 7 tâches (Silver → qualité → Gold → MLlib → démo Hudi).
5. **MinIO** → `silver/offres/` et `gold/` : tables Hudi (dossier `.hoodie`, partitions `posted_month=…`).
6. **Streamlit** → rafraîchir : compétences, tendances, métiers, associations, clusters, qualité.
7. **Upsert / incrémental** : laisser tourner le producteur quelques minutes (il émet des mises à jour d'offres), relancer le DAG, lire la sortie de la tâche `hudi_incremental_demo` (commits, requête incrémentale, time travel).
8. **MLflow** → http://localhost:5000 → expérience `adia11-job-clusters` : après la tâche `ml_job_clusters`, un run avec ses paramètres (Word2Vec, KMeans), ses métriques (silhouette pour chaque k), ses artefacts (CSV, modèles Spark) et un sous-run par k testé. Les artefacts sont stockés dans MinIO (`datalake/mlflow/`).

Arrêt : `docker compose down` (ajouter `-v` pour supprimer les données).

## Structure du dépôt

```
docker-compose.yml          plateforme complète (9 services)
.env.example                variables d'environnement optionnelles (MinIO pour MLflow, port MLflow)
requirements-dev.txt        dépendances pour les tests et le notebook, sans Docker
PROJECT_COMPLETION_STATUS.md  journal de la finalisation du projet
.github/workflows/ci.yml    intégration continue GitHub Actions (tests, Compose, notebook)
producer/                   [Étudiant 1] source et ingestion Kafka
  producer.py                 producteur (génération ou rejeu d'un CSV Kaggle)
  job_generator.py            générateur d'offres réalistes, mises à jour, doublons, bruit
spark/
  submit.sh                   spark-submit avec Hudi + S3A + Kafka
  jobs/
    common.py                 [Étudiant 2] chemins du lac, session Spark, helpers Hudi
    01_stream_kafka_to_bronze.py   [Étudiant 1/2] Structured Streaming Kafka -> Bronze
    02_bronze_to_silver_hudi.py    [Étudiant 2] nettoyage + upsert Hudi (Silver)
    03_silver_to_gold_hudi.py      [Étudiant 3] agrégats Spark SQL -> Gold Hudi
    04_ml_job_clusters.py          [Étudiant 3] MLlib Word2Vec + KMeans (+ suivi MLflow)
    05_quality_check.py            [Étudiant 4] contrôle qualité bloquant
    06_hudi_incremental_demo.py    [Étudiant 2] requête incrémentale et time travel
    transforms.py             parsing, nettoyage, compétences, agrégats (testables)
    ml_pipeline.py            pipeline MLlib
    skills_dictionary.py      dictionnaire de ~70 compétences, règles de métiers
    tracking.py               suivi des expériences MLflow (optionnel, ne bloque jamais le job)
    data_catalog.py           catalogue de données : dictionnaire, lignage, contrôle de schéma
mlflow/                     image Docker du serveur MLflow
airflow/                    [Étudiant 4] image Docker et DAG adia11_weekly_trends
dashboard/                  [Étudiant 4] application Streamlit
notebooks/                  notebook Jupyter : le pipeline rejoué en local avec les vrais modules
tests/                      tests Spark locaux (sans Docker) : pipeline, MLflow, gouvernance, notebook
docs/                       cahier des charges et rapport (.md, .docx, .pdf), guide de soutenance, présentation, schéma, gouvernance, concepts du cours, validation_finale.md
```

La répartition ci-dessus suit celle du guide (E1 sources/Kafka, E2 lac/Hudi, E3 Spark, E4 Airflow/dashboard). Docker Compose et l'intégration finale sont faits ensemble.

## Note sur MinIO

MinIO a supprimé ses images Docker Hub (`minio/minio`, `minio/mc`). Le projet utilise donc `cgr.dev/chainguard/minio:latest` (téléchargeable sans compte). Si cette image devient indisponible, remplacer la ligne `image:` du service `minio` par une autre image compatible MinIO ou S3 (par exemple `pgsty/silo`, ou une image construite depuis les sources archivées de MinIO) ; le reste du projet n'a pas à changer, le bucket étant créé par le code (`ensure_bucket` dans `spark/jobs/common.py`).

## Données

Par défaut, le producteur **rejoue un jeu de données Kaggle** (« Data Science Job Postings & Skills », offres LinkedIn) à 100 messages/s. Les CSV ne sont pas dans le dépôt. Avant le premier lancement :
1. Télécharger `job_postings.csv` et `job_summary.csv` dans le dossier `data/`.
2. Lancer `python scripts/prepare_kaggle_dataset.py` : il crée `data/jobs_merged.csv`, lu par le producteur.

Sans ces fichiers, on peut utiliser des offres **simulées** (tendances sur 18 mois, mises à jour, doublons, bruit). Dans `docker-compose.yml`, remplacer la commande du service `producer` par
`["python", "producer.py", "--mode", "generate", "--backfill", "4000", "--rate", "3"]`.

Tests de la logique Spark, sans Docker : `pip install -r requirements-dev.txt`, puis `pytest -q tests/`.

## Choix techniques en bref

- **Kafka (KRaft)** : pas de ZooKeeper, un seul conteneur ; clé = `job_id` pour garder l'ordre des versions d'une offre.
- **Bronze = JSON brut + métadonnées Kafka** : on ne perd rien, on peut tout rejouer.
- **Hudi Copy-on-Write** (`HUDI_TABLE_TYPE=MERGE_ON_READ` pour changer) : lectures simples et rapides, adapté à des tables Silver/Gold lues souvent et mises à jour par lots. `DefaultHoodieRecordPayload` + précombinaison sur `updated_at` : une version ancienne arrivée en retard n'écrase jamais une version récente.
- **Compétences par dictionnaire + regex à frontières de mots** : explicable, rapide, sans modèle ; `java` ≠ `javascript`, `sql` ≠ `postgresql`.
- **MLlib** : Tokenizer → StopWords (EN+FR) → Word2Vec → KMeans (cosinus), `k` choisi par silhouette.
- **MLflow, en complément et non bloquant** : le suivi des entraînements (paramètres, silhouette par k, modèles) passe par `spark/jobs/tracking.py`. Sans `MLFLOW_TRACKING_URI`, ou si le serveur est arrêté, le job ML s'exécute normalement. Les artefacts vont dans MinIO via le serveur MLflow (`--serve-artifacts`) : les clients n'ont pas besoin des identifiants MinIO.
- **Gouvernance légère** : un catalogue de données en Python (`data_catalog.py`), vérifié par un test et par une règle de qualité, plutôt qu'une plateforme dédiée.
- **Streamlit lit des copies Parquet « à plat »** du Gold (`gold_export/`) : le tableau de bord n'a pas besoin de Spark.
- **Spark en mode local** dans le conteneur (adapté à la taille des données et à une machine d'étudiant) ; passer `SPARK_MASTER=spark://…` suffit pour un vrai cluster.

## Suivi des expériences avec MLflow

- Le service `mlflow` démarre avec le reste (`docker compose up`) ; interface : http://localhost:5000.
- La tâche `ml_job_clusters` du DAG enregistre un run : paramètres relus depuis les modèles entraînés, silhouette pour chaque k (un sous-run par k), `cluster_metrics.csv`, `cluster_summary.csv` et les deux modèles Spark. Variable utilisée : `MLFLOW_TRACKING_URI` (déjà fournie au service `airflow`) ; nom d'expérience : `MLFLOW_EXPERIMENT_NAME` (défaut `adia11-job-clusters`).
- Hors Docker (notebook, tests) : `MLFLOW_TRACKING_URI=file:./mlruns` suffit, ou `http://localhost:5000` pour envoyer les runs au serveur de la plateforme.
- Les identifiants MinIO du service `mlflow` viennent de `MINIO_ACCESS_KEY` / `MINIO_SECRET_KEY` (valeurs par défaut identiques à celles du service `minio`) : voir `.env.example`.

## Notebook Jupyter

`notebooks/adia11_pipeline_demo.ipynb` rejoue toute la chaîne **en local, sans Docker**, en important les vrais modules du projet : source simulée → Bronze → Silver (nettoyage, compétences, dédoublonnage) → contrôle qualité et schéma → Gold (Spark SQL) → clustering MLlib → suivi MLflow. Il est livré avec ses sorties et ses graphiques.

```bash
pip install -r requirements-dev.txt     # Java requis (Spark)
jupyter lab notebooks/adia11_pipeline_demo.ipynb
# ou, sans interface : jupyter nbconvert --to notebook --execute notebooks/adia11_pipeline_demo.ipynb
```

## CI/CD : GitHub Actions

Le workflow `.github/workflows/ci.yml` s'exécute à chaque `push` et `pull request` (onglet **Actions** du dépôt GitHub), sans secret :

1. **Tests pytest** (Java 17, Python 3.11, `requirements-dev.txt`) : logique Spark, MLflow, gouvernance, structure du notebook ;
2. **Compose + syntaxe** : `docker compose config --quiet` et compilation de tout le code Python ;
3. **Notebook** : exécution complète de `adia11_pipeline_demo.ipynb`.

C'est de l'**intégration continue** (vérifier chaque modification automatiquement). Il n'y a pas de déploiement automatique (CD) : le déploiement du projet est la commande `docker compose up`. Les mêmes vérifications se lancent à la main : `pytest -q tests/`, `docker compose config --quiet`.

## Gouvernance des données et concepts du cours

- `docs/gouvernance_donnees.md` : qualité, quarantaine, traçabilité, lignage, dictionnaire de données (généré par `python spark/jobs/data_catalog.py`).
- `docs/concepts_cours.md` : ACID, BASE, CAP, SCD, SQL / NoSQL expliqués avec l'architecture réelle du projet.

## Git et suivi des contributions

Le guide exige un **dépôt Git commun, un compte par membre** (la note individuelle s'appuie sur les contributions visibles). L'archive fournie **ne contient pas de dossier `.git`** : ce n'est pas un dépôt. Avant la soutenance :

```bash
git init -b main && git add . && git commit -m "ADIA-11 : version finale"   # si le dépôt n'existe pas encore
git remote add origin <url du dépôt GitHub ou GitLab du groupe> && git push -u origin main
git shortlog -sn --all                                               # contributions par membre
```

Le `.gitignore` exclut caches, `.env`, `mlruns/` et fichiers générés. Le workflow CI se déclenche dès le premier `push` sur GitHub.

## Tests

Sans Docker : `pip install -r requirements-dev.txt && pytest -q tests/` (Java requis ; environ 2 minutes).

| Fichier | Contenu |
|---|---|
| `tests/test_pipeline_local.py` | 7 tests d'origine : extraction des compétences, Silver sans doublon, quarantaine, version la plus récente, Gold, clustering |
| `tests/test_tracking_mlflow.py` | suivi MLflow : paramètres, métriques, artefacts, sous-runs, désactivation, serveur injoignable |
| `tests/test_governance.py` | catalogue de données cohérent avec les schémas réels, les chemins du lac, la doc générée |
| `tests/test_notebook.py` | structure et cohérence du notebook |

`python tests/test_pipeline_local.py` affiche un résumé chiffré ; une sortie type est dans `docs/resultats_test_local.txt`.

## Dépannage

- *Le tableau de bord affiche « zone Gold vide »* : le DAG n'a pas encore tourné ; le déclencher dans Airflow.
- *Tâche Spark lente au premier passage* : téléchargement des jars via Ivy (mis en cache dans le volume `ivy-cache`).
- *`check_bronze_not_empty` échoue* : attendre 1 à 2 minutes que `spark-streaming` ait écrit ses premiers fichiers (`docker compose logs -f spark-streaming`).
- *Manque de mémoire* : réduire `--backfill` du producteur ou fixer `SPARK_DRIVER_MEMORY=1g`.
- *MLflow n'affiche aucun run* : lancer le DAG jusqu'à la tâche `ml_job_clusters`, puis regarder la sortie de cette tâche (ligne `[mlflow] run … enregistré` ou `[mlflow] suivi ignoré (…)`). Le suivi ne fait jamais échouer le job.
- *Le service `mlflow` ne démarre pas* : `docker compose logs mlflow` ; la version de SQLAlchemy est épinglée dans `mlflow/Dockerfile` (MLflow 2.16.2 ne démarre pas avec SQLAlchemy ≥ 2.1).
- *Réinitialiser tout* : `docker compose down -v`.
