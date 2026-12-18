---
title: "Cahier des charges — Projet Big Data ADIA-11"
subtitle: "Analyse des offres d'emploi et des compétences"
author: "Master d'Excellence ADIA — Groupe G2"
date: "Novembre 2026"
---

# 1. Contexte et problématique

Les étudiants et les jeunes diplômés veulent savoir quelles compétences et quels métiers sont réellement demandés sur le marché. Les offres d'emploi sont nombreuses, publiées sur plusieurs sites, en plusieurs langues (français, anglais), souvent dupliquées et modifiées après publication. Les exploiter à la main est impossible.

**Problématique :** comment collecter en continu des offres d'emploi, les stocker de manière fiable et historisée, en extraire automatiquement les compétences, puis restituer les tendances (compétences les plus demandées, en hausse ou en baisse, métiers proches) ?

# 2. Objectifs

1. Ingérer en continu un flux d'offres d'emploi avec Apache Kafka.
2. Organiser un Data Lake en zones **Bronze / Silver / Gold** avec MinIO et Apache Hudi (upserts, requêtes incrémentales, historique).
3. Extraire les compétences, classer les offres par métier, calculer des indicateurs avec Spark (DataFrames, Spark SQL, Structured Streaming, MLlib).
4. Regrouper automatiquement les métiers proches (Word2Vec + KMeans).
5. Orchestrer les traitements avec Apache Airflow et contrôler la qualité des données.
6. Restituer les résultats dans un tableau de bord Streamlit.
7. Déployer toute la plateforme avec une seule commande Docker Compose.

# 3. Périmètre

**Inclus :** flux d'offres (simulé ou rejeu d'un CSV Kaggle), ingestion, stockage, nettoyage, extraction de compétences, agrégats, clustering, orchestration hebdomadaire, tableau de bord, contrôle qualité, tests.

**Exclus :** collecte (scraping) directe de sites d'emploi, recommandation personnalisée de postes, cluster Spark multi-machines (le mode local suffit pour le volume étudié).

# 4. Sources de données

| Source | Description | Usage |
|---|---|---|
| LinkedIn Job Postings (Kaggle) | offres réelles : titre, description, lieu, salaire, date | rejeu en flux (`--mode csv`) |
| Data Science Job Postings (Kaggle) | offres data / IA | rejeu en flux (`--mode csv`) |
| Générateur d'offres (fourni) | 13 métiers, ~70 compétences, tendances sur 18 mois, mises à jour, doublons, bruit | mode par défaut, sans compte ni téléchargement |

**Schéma d'un message du topic `offres` (JSON) :** `job_id`, `title`, `company`, `city`, `country`, `contract_type`, `experience_level`, `description`, `posted_date`, `salary_min`, `salary_max`, `source`, `updated_at`, `event_type` (`new` ou `update`).

# 5. Architecture

![Architecture de la plateforme](architecture.png)

**Flux de la donnée :** le producteur Python publie les offres dans le topic Kafka `offres`. Spark Structured Streaming les écrit **brutes** dans la zone Bronze (MinIO, Parquet). Chaque semaine, Airflow lance les jobs Spark batch : nettoyage et upsert dans la table Hudi Silver, contrôle qualité, agrégats Gold (Hudi), clustering MLlib. Des copies Parquet du Gold alimentent le tableau de bord Streamlit.

# 6. Spécifications par couche

## 6.1 Sources et ingestion (Kafka)
- Topic `offres`, 3 partitions, clé de message = `job_id` (toutes les versions d'une offre dans la même partition, donc ordonnées).
- Producteur Python (`confluent-kafka`) : backfill de 4 000 offres, puis flux continu de 3 messages par seconde ; émission d'offres neuves (≈ 84 %), de mises à jour (≈ 12 %), de doublons exacts (≈ 4 %) et de quelques messages corrompus (0,5 %).
- Kafka en mode KRaft (sans ZooKeeper) ; Kafka UI pour la démonstration.

## 6.2 Data Lake — zone Bronze (MinIO)
- Spark Structured Streaming lit Kafka et écrit en Parquet dans `s3a://datalake/bronze/offres/`, partitionné par `ingest_date`.
- Contenu : message JSON **non modifié** (`raw_value`) + clé, topic, partition, offset, horodatage Kafka, horodatage d'ingestion.
- Point de reprise (checkpoint) dans MinIO : aucun message perdu ni dupliqué après un redémarrage.

## 6.3 Lakehouse Hudi — zones Silver et Gold
- **Silver** `silver/offres` : table Hudi Copy-on-Write, clé `job_id`, précombinaison `updated_at`, partition `posted_month`. Offres nettoyées (casse, espaces, HTML, villes manquantes), dédoublonnées, avec la liste des compétences, le métier et le salaire moyen.
- **Gold** (tables Hudi) : `skills_monthly`, `category_monthly`, `skill_ranking`, `skill_cooccurrence`, `job_clusters`, `cluster_summary`.
- Quarantaine `silver/offres_rejets` : messages illisibles ou sans champs obligatoires.
- Démonstration des requêtes incrémentales et du time travel Hudi.

## 6.4 Traitements Spark
- **DataFrames** : parsing JSON, nettoyage, extraction des compétences (dictionnaire de ~70 compétences, expressions régulières à frontières de mots), classification des métiers (8 catégories), dédoublonnage par fenêtre.
- **Spark SQL** : agrégats Gold (compétence × métier × ville × mois), classement mensuel avec `RANK()`, évolution par `LAG()`, co-occurrences par auto-jointure.
- **Structured Streaming** : Kafka → Bronze en micro-batchs de 30 secondes.
- **MLlib** : RegexTokenizer, StopWordsRemover (EN+FR), Word2Vec, Normalizer, KMeans (distance cosinus) ; le nombre de clusters est choisi par coefficient de silhouette.

## 6.5 Orchestration (Airflow)
DAG `adia11_weekly_trends` (`@weekly`, déclenchable à la main) :
`check_bronze_not_empty → bronze_to_silver_hudi → quality_check → silver_to_gold_hudi → ml_job_clusters → hudi_incremental_demo → pipeline_done`.
Si `quality_check` échoue (règle critique), Gold et ML ne s'exécutent pas.

## 6.6 Tableau de bord (Streamlit)
Indicateurs (offres, compétences, villes), compétences les plus demandées, carte de chaleur métier × compétence, tendances mensuelles, compétences en hausse / en baisse, offres par métier et par ville, salaires annoncés, associations de compétences, clusters de métiers, rapport de qualité. Filtres : période, métiers, villes.

## 6.7 Déploiement (Docker Compose)
Un seul `docker-compose.yml` : kafka, kafka-init, kafka-ui, producer, minio, spark-streaming, airflow, dashboard (le bucket MinIO est créé par le code Spark) ; la version finale ajoute le service mlflow (suivi des expériences). Démarrage par `docker compose up -d --build`.

# 7. Exigences non fonctionnelles

| Exigence | Critère |
|---|---|
| Reproductibilité | plateforme lancée par une seule commande, README clair |
| Idempotence | rejouer Silver / Gold ne crée aucun doublon (upsert Hudi) |
| Traçabilité | Bronze conservé brut, historique Hudi, quarantaine des rejets |
| Qualité | contrôle automatique bloquant avant le calcul du Gold |
| Performance | démarrage complet < 10 min sur un poste à 8 Go de RAM ; DAG complet < 15 min sur 4 000 offres |
| Maintenabilité | transformations pures testables sans Docker (`tests/`) |

# 8. Répartition du travail (4 étudiants)

| Étudiant | Responsabilité | Livrables dans le dépôt |
|---|---|---|
| 1 | Sources de données et ingestion Kafka | `producer/`, topic `offres`, `01_stream_kafka_to_bronze.py` |
| 2 | Data Lake et Lakehouse Hudi | `common.py`, `02_bronze_to_silver_hudi.py`, `06_hudi_incremental_demo.py`, zones Bronze / Silver |
| 3 | Traitements Spark (SQL, DataFrames, MLlib) | `transforms.py`, `03_silver_to_gold_hudi.py`, `ml_pipeline.py`, `04_ml_job_clusters.py` |
| 4 | Orchestration Airflow et tableau de bord | `airflow/`, `05_quality_check.py`, `dashboard/` |
| Tous | Docker Compose, intégration, tests, rapport, soutenance | `docker-compose.yml`, `README.md`, `tests/`, `docs/` |

# 9. Planning

| Semaine | Travaux | Jalon |
|---|---|---|
| 1 | Choix du sujet, cahier des charges, dépôt Git, squelette Docker Compose | cahier des charges remis |
| 2 | Producteur Kafka, topic, zone Bronze | messages visibles dans Kafka UI et MinIO |
| 3 | Nettoyage, table Hudi Silver, extraction des compétences | Silver interrogeable |
| 4 | Agrégats Gold, MLlib, DAG Airflow | DAG complet au vert |
| 5 | Tableau de bord, contrôle qualité, tests | démonstration de bout en bout |
| 6 | Rapport, support de présentation, répétition de la soutenance | livraison finale |

# 10. Risques et parades

| Risque | Parade |
|---|---|
| Ressources insuffisantes (RAM) | Spark en mode local limité à 2 Go, volume de départ réglable (`--backfill`) |
| Téléchargement des jars au premier lancement | cache Ivy persistant (volume Docker) |
| Données Kaggle indisponibles | générateur intégré, sans compte |
| Faux positifs d'extraction de compétences | frontières de mots, cas particuliers, tests unitaires |
| Version ancienne d'une offre arrivée en retard | `DefaultHoodieRecordPayload` + précombinaison sur `updated_at` |

# 11. Critères d'acceptation

1. `docker compose up -d --build` démarre tous les services sans intervention.
2. Les messages sont visibles dans Kafka UI et la zone Bronze se remplit.
3. Le DAG s'exécute de bout en bout ; la table Hudi Silver ne contient aucun doublon de `job_id`.
4. Une mise à jour d'offre modifie la ligne existante (upsert) sans créer de doublon.
5. Le tableau de bord affiche les indicateurs, les tendances et les clusters.
6. Les tests locaux (`pytest tests/`) passent.
