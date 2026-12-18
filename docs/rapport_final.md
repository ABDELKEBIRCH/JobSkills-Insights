---
title: "Rapport final — Projet Big Data ADIA-11"
subtitle: "Analyse des offres d'emploi et des compétences : de Kafka au tableau de bord"
author: "Master d'Excellence ADIA — Groupe G2"
date: "Novembre 2026"
---

# Résumé

Ce projet construit une plateforme Big Data complète qui collecte en continu des offres d'emploi, les stocke dans un Data Lake structuré en zones Bronze / Silver / Gold avec Apache Hudi, en extrait les compétences avec Apache Spark, regroupe les métiers proches avec MLlib et restitue les tendances dans un tableau de bord. Les traitements sont orchestrés par Apache Airflow, les entraînements du modèle sont suivis avec MLflow, une intégration continue (GitHub Actions) exécute les tests, un notebook Jupyter rejoue le pipeline, et toute la plateforme démarre avec une seule commande Docker Compose.

# 1. Introduction

## 1.1 Contexte et problématique
Le marché de l'emploi numérique évolue vite : de nouvelles compétences (LLM, RAG, Databricks) apparaissent pendant que d'autres reculent (Hadoop). Les offres sont publiées sur plusieurs sites, en français et en anglais, souvent dupliquées et modifiées après publication. **Comment suivre automatiquement les compétences et métiers les plus demandés ?**

## 1.2 Objectifs
Ingérer un flux d'offres, le stocker de façon fiable et historisée, extraire les compétences, calculer des indicateurs et des tendances, regrouper les métiers proches, orchestrer et contrôler la qualité, restituer visuellement, déployer en une commande.

# 2. Architecture

![Architecture de la plateforme](architecture.png)

*Architecture finale (avec MLflow, GitHub Actions, notebook et gouvernance) ; le schéma de départ est conservé dans `docs/architecture_initiale.png`.*

La plateforme suit la chaîne imposée : **sources → ingestion Kafka → Data Lake Bronze → Lakehouse Hudi Silver / Gold → traitement Spark → tableau de bord**, orchestrée par Airflow et déployée par Docker Compose.

| Couche | Technologie | Rôle |
|---|---|---|
| Sources | générateur d'offres / CSV Kaggle | flux d'offres JSON |
| Ingestion | Apache Kafka 3.7 (KRaft) | topic `offres`, 3 partitions |
| Data Lake | MinIO (compatible S3) | zone Bronze brute |
| Lakehouse | Apache Hudi 0.15 | tables Silver et Gold, upserts |
| Traitement | Apache Spark 3.5 | DataFrames, Spark SQL, Structured Streaming, MLlib |
| Orchestration | Apache Airflow 2.9 | DAG hebdomadaire |
| Suivi des expériences ML | MLflow 2.16 | paramètres, métriques et modèles du clustering ; artefacts dans MinIO |
| Restitution | Streamlit + Plotly | tableau de bord |
| Déploiement | Docker Compose | une seule commande (9 services) |
| Intégration continue | GitHub Actions | tests, validation de Compose, exécution du notebook |

# 3. Choix techniques et justifications

- **Kafka en KRaft** : un seul conteneur pour le broker, sans ZooKeeper, donc une plateforme plus légère. La clé de message est `job_id` : toutes les versions d'une offre vont dans la même partition et restent ordonnées, ce qui rend les mises à jour exploitables.
- **Bronze brut** : le JSON reçu est conservé sans modification avec les métadonnées Kafka. On peut ainsi rejouer tous les traitements si une règle de nettoyage change.
- **Hudi Copy-on-Write** : les tables Silver et Gold sont lues souvent et mises à jour par lots ; le COW donne des lectures simples (fichiers Parquet) sans compaction. Le choix Merge-on-Read reste possible par la variable `HUDI_TABLE_TYPE`, utile pour des écritures très fréquentes.
- **Upsert avec `DefaultHoodieRecordPayload`** : la précombinaison sur `updated_at` garantit qu'une version ancienne arrivée en retard n'écrase pas une version récente.
- **Extraction par dictionnaire et expressions régulières** : approche explicable, rapide et sans entraînement. Les frontières de mots évitent les faux positifs classiques (`java` / `javascript`, `sql` / `postgresql`) et un cas particulier traite « tableau de bord » différemment de l'outil Tableau.
- **Streamlit sur copies Parquet** : le tableau de bord lit des copies « à plat » du Gold ; il n'a pas besoin de Spark ni de lire les métadonnées Hudi.
- **MLflow en complément** : il garde la trace de chaque entraînement (paramètres, silhouette par k, modèles) pour comparer les essais ; il est optionnel et ne change pas la logique d'entraînement. Le serveur écrit ses artefacts dans MinIO, déjà présent, au lieu d'ajouter un autre stockage.
- **Gouvernance légère** : un catalogue de données en Python, vérifié par des tests et par une règle de qualité, plutôt qu'une plateforme dédiée, disproportionnée pour ce projet.
- **Spark en mode local** : la taille des données (milliers d'offres) ne justifie pas un cluster ; le même code s'exécute sur un cluster en changeant `SPARK_MASTER`.

# 4. Réalisation de chaque couche

## 4.1 Sources et ingestion Kafka *(Étudiant 1)*
Le producteur (`producer/producer.py`) publie des offres JSON. Deux modes : génération (`job_generator.py`) ou rejeu d'un CSV Kaggle. Le générateur reproduit les difficultés réelles : **tendances** dans le temps (LLM, RAG en hausse ; Hadoop en baisse), **mises à jour** d'offres (même `job_id`, `updated_at` plus récent), **doublons** exacts, **bruit** (casse, espaces, HTML, villes manquantes) et **messages corrompus**. Une phase de backfill (4 000 offres) remplit rapidement le lac, puis un flux continu de 3 messages par seconde simule l'arrivée de nouvelles offres. Le topic est créé au démarrage par le service `kafka-init`.

## 4.2 Data Lake Bronze *(Étudiants 1 et 2)*
Le job `01_stream_kafka_to_bronze.py` lit Kafka avec Structured Streaming et écrit en Parquet dans `s3a://datalake/bronze/offres/` (partition `ingest_date`). Chaque ligne contient le message brut (`raw_value`) et ses métadonnées (partition, offset, horodatage). Un point de reprise (checkpoint) garantit la reprise sans perte après un redémarrage.

## 4.3 Lakehouse Hudi : Silver *(Étudiant 2)*
Le job `02_bronze_to_silver_hudi.py` :

1. parse le JSON avec un schéma explicite ; les messages illisibles vont en quarantaine ;
2. normalise les champs (titre et ville en casse normale, suppression du HTML et des espaces multiples, ville manquante → « Non précisée », salaires non positifs → nuls) ;
3. extrait les compétences, classe le métier et calcule le salaire moyen ;
4. écarte les offres invalides (identifiant, titre, date manquants) vers la quarantaine ;
5. ne garde que la **version la plus récente** de chaque `job_id` (fenêtre `row_number` sur `updated_at` puis offset Kafka) ;
6. écrit par **upsert** dans la table Hudi `silver_offres` (clé `job_id`, partition `posted_month`).

Comme l'upsert est idempotent, relancer le job ne crée jamais de doublon. Le job `06_hudi_incremental_demo.py` montre la timeline des commits, une **requête incrémentale** (offres modifiées depuis un commit) et un **time travel** (état de la table à un commit passé).

## 4.4 Traitements Spark : Gold et MLlib *(Étudiant 3)*
**Spark SQL** (`transforms.build_gold`) calcule : les compétences par mois, métier et ville ; le classement mensuel (`RANK()`), la part des offres et l'évolution en points (`LAG()`) ; les co-occurrences de compétences (auto-jointure) ; les indicateurs globaux. Les tables Gold sont écrites en Hudi (clé composite `gold_key`) et exportées en Parquet.

**MLlib** (`ml_pipeline.py`) regroupe les offres : `RegexTokenizer → StopWordsRemover (EN + FR) → Word2Vec → Normalizer → KMeans` (distance cosinus). Le texte vectorisé est le **titre et les compétences extraites** : un premier essai sur la description complète regroupait les offres par style de rédaction (modèles de phrases) et non par métier. Le nombre de clusters est choisi parmi {5, 6, 8, 10, 12} par le coefficient de silhouette.

## 4.5 Orchestration et contrôle qualité *(Étudiant 4)*
Le DAG `adia11_weekly_trends` enchaîne : vérification de la zone Bronze, Silver, **contrôle qualité**, Gold, clustering, démonstration Hudi. Le contrôle qualité (`05_quality_check.py`) applique sept règles : 4 critiques (Silver non vide, aucun doublon de `job_id`, aucun titre nul, aucune date nulle) qui **bloquent** la suite du DAG, et 3 alertes (part d'offres sans compétence, villes non précisées, taux de rejets).

## 4.6 Tableau de bord *(Étudiant 4)*
L'application Streamlit propose six onglets : compétences (classement, carte de chaleur métier × compétence), tendances (évolution mensuelle, compétences en hausse et en baisse), métiers et villes (volumes, salaires), associations de compétences, clusters de métiers, qualité des données. Les filtres (période, métiers, villes) s'appliquent à tous les graphiques.

## 4.7 Déploiement *(tous)*
Un seul `docker-compose.yml` démarre neuf services (kafka, kafka-init, kafka-ui, producer, minio, spark-streaming, airflow, mlflow, dashboard ; le bucket MinIO est créé par le code Spark, il n'y a pas de service `minio-init`). L'image Airflow embarque Java 17 et PySpark pour exécuter les jobs Spark ; le service `spark-streaming` utilise la même image.

## 4.8 Suivi des expériences avec MLflow *(finalisation)*
Le module `spark/jobs/tracking.py` enregistre chaque entraînement du clustering dans **MLflow** sans modifier la logique d'entraînement : paramètres relus depuis les modèles entraînés (Word2Vec, KMeans), coefficient de silhouette pour chaque k testé (un sous-run par k), `cluster_metrics.csv`, `cluster_summary.csv` et les modèles Spark. Le serveur MLflow est un service de Docker Compose (interface sur le port 5000) ; ses artefacts sont stockés dans MinIO (`s3://datalake/mlflow`). Le suivi est **optionnel et non bloquant** : sans serveur ou sans variable `MLFLOW_TRACKING_URI`, le job ML s'exécute comme avant.

## 4.9 Notebook Jupyter *(finalisation)*
`notebooks/adia11_pipeline_demo.ipynb` rejoue la chaîne complète en local, sans Docker, avec les vrais modules du projet (générateur, `transforms`, `data_catalog`, `ml_pipeline`, `tracking`) : messages Kafka simulés, Bronze, Silver, contrôle de schéma, Gold en Spark SQL, clustering, suivi MLflow. Il est livré exécuté, avec ses graphiques.

## 4.10 Intégration continue : GitHub Actions *(finalisation)*
Le workflow `.github/workflows/ci.yml` lance à chaque `push` et `pull request` : les tests pytest (Java 17, Python 3.11), la validation de `docker-compose.yml` avec la compilation du code Python, et l'exécution du notebook. Il n'y a pas de déploiement continu : le déploiement reste `docker compose up`.

## 4.11 Gouvernance des données *(finalisation)*
Qualité (8 règles dont 4 critiques bloquantes), quarantaine des rejets, traçabilité (offsets Kafka, commits Hudi, runs MLflow), lignage et **catalogue de données** (`spark/jobs/data_catalog.py`, dictionnaire des colonnes et graphe de lignage). Une règle de qualité vérifie que le schéma réel de Silver correspond au catalogue, et un test garde le catalogue cohérent avec le code. Détails : `docs/gouvernance_donnees.md`.

## 4.12 Concepts du cours
ACID (garanti par les commits Hudi sur Silver et Gold), BASE et cohérence à terme (retard Bronze, Silver, Gold), SQL et NoSQL (Spark SQL ; pas de base NoSQL), CAP (déploiement mono-nœud : compromis non exercé), SCD (Silver équivaut au type 1 ; historique dans Bronze et Hudi) sont expliqués avec l'architecture réelle dans `docs/concepts_cours.md`.

# 5. Résultats

Les résultats ci-dessous proviennent d'une exécution **locale de la logique Spark** (`python tests/test_pipeline_local.py`, sortie complète dans `docs/resultats_test_local.txt`) sur 4 000 messages issus du générateur. Les données sont simulées : ces chiffres valident le fonctionnement des traitements, ils ne décrivent pas le marché réel.

## 5.1 Nettoyage et dédoublonnage
| Mesure | Valeur |
|---|---|
| Messages Bronze | 4 000 |
| Offres uniques en Silver (après dédoublonnage des mises à jour et doublons) | 3 385 |
| Messages en quarantaine | 84 dont 42 JSON corrompus (les autres : offres sans date de publication) |
| Compétences distinctes détectées | 66 |
| Compétences par offre (moyenne) | 6,96 |
| Villes / entreprises | 13 / 30 |

## 5.2 Compétences les plus demandées
| Rang | Compétence | Offres |
|---|---|---|
| 1 | git | 1 784 |
| 2 | python | 1 748 |
| 3 | sql | 1 598 |
| 4 | docker | 1 165 |
| 5 | ci/cd | 918 |
| 6 | kubernetes | 800 |
| 7 | aws | 664 |
| 8 | machine learning | 588 |

Les tendances injectées dans le générateur sont bien retrouvées (par exemple `llm` : 467 offres au total, concentrées sur les derniers mois). Le dernier mois est partiel, ce qui rend ses variations plus bruitées.

## 5.3 Clustering des métiers (MLlib)
| k | 5 | **6** | 8 | 10 | 12 |
|---|---|---|---|---|---|
| Silhouette (cosinus) | 0,56 | **0,72** | 0,61 | 0,55 | 0,57 |

Avec k = 6, la **pureté** (part des offres dont le métier est celui dominant dans leur cluster) vaut **0,93**. Les six clusters sont lisibles :

| Cluster | Offres | Métier dominant | Compétences dominantes |
|---|---|---|---|
| 0 | 414 | IA / Machine Learning | python, docker, machine learning, llm, rag, deep learning |
| 1 | 1 086 | Développement Web / Logiciel | git, javascript, sql, ci/cd, node.js, mongodb |
| 2 | 348 | Data Science | statistics, python, machine learning, sql, mlops |
| 3 | 408 | Data Engineering | sql, python, spark, etl, databricks, dbt, airflow |
| 4 | 579 | DevOps / Cloud | linux, docker, ci/cd, kubernetes, aws, terraform |
| 5 | 550 | Data Analyse / BI | sql, excel, power bi, snowflake, superset, tableau |

## 5.4 Captures d'écran de la plateforme *(à insérer après `docker compose up`)*
Insérer ici les captures prises pendant la démonstration : `docker compose ps`, Kafka UI (topic `offres`), console MinIO (zones Bronze / Silver / Gold), DAG Airflow au vert, Spark UI du streaming, les onglets du tableau de bord.

# 6. Tests

Les tests automatiques (`pytest tests/`) comptent à l'origine sept tests, qui vérifient : les frontières de mots de l'extraction de compétences, l'absence de doublons et de valeurs nulles en Silver, la mise en quarantaine des messages corrompus, la règle « la version la plus récente gagne » (y compris pour un message en retard), le taux de détection des compétences, l'unicité des clés Gold, et la cohérence du clustering (pureté > 0,6).

Trois fichiers de tests ont été ajoutés à la finalisation : `test_tracking_mlflow.py` (paramètres, métriques, artefacts et sous-runs MLflow ; désactivation du suivi ; serveur injoignable sans échec du pipeline), `test_governance.py` (catalogue de données cohérent avec les schémas réels, les chemins du lac et la documentation générée) et `test_notebook.py` (structure du notebook). Ils s'exécutent sans Docker, comme les sept tests d'origine.

# 7. Limites et perspectives

- **Données simulées** par défaut ; le mode CSV permet de rejouer de vraies offres Kaggle.
- **Dictionnaire de compétences** : il ne détecte que les compétences listées ; une extraction par NER ou par modèle de langage détecterait des compétences nouvelles.
- **Spark en mode local** : suffisant pour ce volume, à remplacer par un cluster au-delà de quelques millions d'offres.
- **Traitement Silver par lots** hebdomadaires : une version en Structured Streaming vers Hudi donnerait un Silver en quasi temps réel.
- **Sécurité** : identifiants par défaut (MinIO, Airflow) à remplacer hors d'un cadre pédagogique.
- **Lecture des résultats de clustering** : le métier « dominant » d'un cluster est déduit de l'intitulé par des règles, et le clustering utilise aussi l'intitulé ; la pureté de 0,93 est donc un contrôle de cohérence, pas une preuve de généralisation. Les données étant simulées, chaque métier a des compétences typiques, ce qui facilite le regroupement.
- **Silver relit tout le Bronze** à chaque exécution du DAG (l'option `--since` existe mais n'est pas utilisée) : le résultat reste correct grâce à l'upsert, mais ce n'est pas incrémental.
- **MLflow** : serveur mono-instance avec base SQLite, suffisant pour la démonstration ; pas de registre de modèles ni de mise en production automatique.
- **CI/CD** : intégration continue seulement (pas de déploiement automatique) ; le workflow ne lance pas la plateforme Docker complète.
- **Gouvernance** : catalogue sans interface de recherche, lignage au niveau des jeux de données, pas de contrôle d'accès par utilisateur.
- **Validation** : la plateforme Docker complète (build des images, MinIO, Airflow) doit être relancée localement après la finalisation ; voir `docs/validation_finale.md` pour ce qui a été exécuté ou seulement vérifié statiquement.

# 8. Contribution de chaque membre

| Membre | Partie | Fichiers principaux |
|---|---|---|
| Étudiant 1 | Sources et ingestion Kafka | `producer/`, `01_stream_kafka_to_bronze.py` |
| Étudiant 2 | Data Lake et Lakehouse Hudi | `common.py`, `02_bronze_to_silver_hudi.py`, `06_hudi_incremental_demo.py` |
| Étudiant 3 | Traitements Spark | `transforms.py`, `03_silver_to_gold_hudi.py`, `ml_pipeline.py`, `04_ml_job_clusters.py` |
| Étudiant 4 | Airflow et tableau de bord | `airflow/`, `05_quality_check.py`, `dashboard/` |

Les ajouts de finalisation (MLflow, intégration continue, notebook, gouvernance, documentation des concepts) sont des contributions de groupe : *le groupe doit indiquer qui les présente à la soutenance*.

*(Remplacer « Étudiant N » par les noms des membres du groupe.)*

# 9. Conclusion

La plateforme, complétée par le suivi MLflow, l'intégration continue, le notebook et la gouvernance, couvre toute la chaîne demandée : ingestion Kafka, Data Lake Bronze, tables Hudi Silver et Gold avec upserts, traitements Spark (DataFrames, Spark SQL, Structured Streaming, MLlib), orchestration Airflow avec contrôle qualité bloquant, tableau de bord et déploiement en une commande. Le sujet ADIA-11 a surtout montré l'importance de la couche Silver : dédoublonnage, normalisation et gestion des versions d'une offre conditionnent la fiabilité de tous les indicateurs.
