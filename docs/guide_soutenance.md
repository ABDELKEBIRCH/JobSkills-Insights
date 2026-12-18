---
title: "Guide de soutenance — ADIA-11"
---

# Plan de la soutenance (≈ 15 min + questions)

| Durée | Qui | Contenu |
|---|---|---|
| 2 min | tous | contexte, problématique, schéma d'architecture |
| 2 min | Étudiant 1 | sources, producteur, topic Kafka |
| 2 min | Étudiant 2 | Bronze, tables Hudi Silver, upsert |
| 3 min | Étudiant 3 | Spark SQL, extraction de compétences, MLlib |
| 2 min | Étudiant 4 | DAG Airflow, qualité, tableau de bord |
| 3 min | tous | **démonstration** : `docker compose up`, Kafka UI, MinIO, DAG, dashboard |
| 1 min | tous | bilan, limites, perspectives |

**À préparer avant le jour J (la démonstration doit être testée) :**
- lancer `docker compose up -d --build` la veille pour mettre en cache les jars Spark ;
- avoir déjà déclenché le DAG une fois (Gold rempli) et laisser le producteur tourner ;
- prévoir des captures d'écran de secours.

# Questions probables, par couche

## Architecture (tous)
- **Pourquoi Bronze / Silver / Gold ?** Bronze garde la donnée brute (rejouable), Silver la nettoie et la dédoublonne, Gold contient des agrégats prêts à l'emploi. Chaque couche a un rôle et une garantie de qualité différents.
- **Parcours complet d'une offre ?** Producteur → Kafka (clé `job_id`) → streaming → Bronze (JSON brut) → Silver (nettoyée, compétences, upsert) → Gold (agrégats) → export Parquet → Streamlit.
- **Pourquoi Spark en mode local ?** Volume de quelques milliers d'offres ; le même code tourne sur un cluster en changeant `SPARK_MASTER`.

## Étudiant 1 — Kafka et sources
- **Pourquoi la clé de message = `job_id` ?** Toutes les versions d'une offre vont dans la même partition, donc dans l'ordre.
- **Pourquoi 3 partitions ?** Parallélisme de lecture ; avec 1 broker, le facteur de réplication est 1.
- **Que fait `acks=all` et `enable.idempotence` ?** Le broker confirme l'écriture et le producteur ne duplique pas un message en cas de réessai.
- **Comment sont simulés les doublons et les mises à jour ?** Dans `job_generator.py` : `duplicate_offer` réémet l'identique, `update_offer` modifie salaire / contrat / description avec un `updated_at` plus récent.
- **KRaft, c'est quoi ?** Kafka gère lui-même ses métadonnées (plus de ZooKeeper).

## Étudiant 2 — Data Lake et Hudi
- **Pourquoi stocker le JSON brut dans Bronze ?** Aucune perte d'information ; on peut corriger une règle et rejouer.
- **Qu'est-ce qu'un upsert Hudi ?** Mise à jour si la clé (`job_id`) existe, insertion sinon. Les doublons sont impossibles.
- **À quoi sert la précombinaison `updated_at` ?** Si deux versions d'une même clé sont dans le même lot, Hudi garde celle dont `updated_at` est le plus grand ; avec `DefaultHoodieRecordPayload`, une version plus ancienne n'écrase pas la version en base.
- **COW ou MOR ?** COW réécrit les fichiers Parquet à chaque mise à jour (lecture simple, écriture plus lourde) ; MOR écrit des journaux et compacte plus tard (écriture rapide, lecture plus complexe). Ici : lectures fréquentes, mises à jour par lots → COW.
- **Requête incrémentale, time travel ?** Lire seulement les changements depuis un commit ; lire la table telle qu'elle était à un commit passé (`06_hudi_incremental_demo.py`).
- **Pourquoi partitionner par `posted_month` ?** Les analyses se font par mois ; Spark ne lit que les partitions utiles.

## Étudiant 3 — Spark et MLlib
- **Comment sont extraites les compétences ?** Dictionnaire de ~70 compétences, expressions régulières à frontières de mots ; `java` ne matche pas `javascript`.
- **Pourquoi pas un modèle de NER ?** Dictionnaire = explicable, rapide, sans données annotées ; limite : ne voit que les compétences listées.
- **Comment est calculée l'évolution d'une compétence ?** `part_pct` (part des offres du mois) puis `LAG` : différence en points avec le mois précédent.
- **Pourquoi Word2Vec + KMeans ?** Word2Vec transforme titre et compétences en vecteur ; KMeans regroupe les vecteurs proches. Distance cosinus car les vecteurs sont normalisés.
- **Comment avez-vous choisi k ?** Test de plusieurs k, coefficient de silhouette maximal (k = 6 : 0,72 sur le test local).
- **Pourquoi titre + compétences et pas la description ?** Les descriptions contiennent des formules génériques ; le clustering regroupait les offres par style de rédaction. Avec titre + compétences, la pureté passe à 0,93.
- **Structured Streaming ?** Lecture de Kafka en micro-batchs de 30 s, écriture Bronze avec checkpoint.

## Étudiant 4 — Airflow, qualité, tableau de bord
- **Pourquoi Airflow et pas un cron ?** Dépendances entre tâches, reprises, historique, interface de suivi.
- **Que se passe-t-il si la qualité échoue ?** `05_quality_check.py` sort en code 1, la tâche passe en échec, Gold et ML ne s'exécutent pas.
- **Quelles règles de qualité ?** Silver non vide, aucun doublon, aucun titre ni date nuls (critiques) ; part d'offres sans compétence, villes inconnues, rejets (alertes).
- **Pourquoi des copies Parquet pour Streamlit ?** Le tableau de bord n'a pas besoin de Spark : lecture directe avec pandas.
- **Comment ajouter une source ?** Nouveau producteur vers le topic `offres` avec le même schéma JSON.

## Finalisation : MLflow, CI/CD, notebook, gouvernance

- **À quoi sert MLflow ici ?** À garder la trace de chaque entraînement du clustering : paramètres (Word2Vec, KMeans), silhouette pour chaque k, fichiers et modèles. On compare les essais dans l'interface (http://localhost:5000). Le code est dans `spark/jobs/tracking.py`.
- **Que se passe-t-il si le serveur MLflow est arrêté ?** Le job ML continue : le suivi est optionnel et attrape ses propres erreurs (message `[mlflow] suivi ignoré`).
- **Où sont stockés les modèles et les métriques ?** Métadonnées dans une base SQLite du serveur MLflow ; artefacts dans MinIO (`datalake/mlflow/`). Les modèles « officiels » restent dans `models/` (comme avant).
- **Qu'est-ce que GitHub Actions ?** Un service qui exécute automatiquement un workflow à chaque `push` : ici les tests pytest, la validation de `docker-compose.yml` et le notebook (`.github/workflows/ci.yml`). C'est de l'intégration continue (CI) ; il n'y a pas de déploiement continu (CD).
- **Pourquoi un notebook ?** Pour expliquer et rejouer la chaîne pas à pas, sans Docker, avec les vrais modules du projet (pas de code recopié).
- **Qu'avez-vous fait pour la gouvernance ?** Règles de qualité (critiques bloquantes et alertes), quarantaine des rejets, traçabilité (offset Kafka, commits Hudi, runs MLflow), catalogue de données avec lignage (`data_catalog.py`), contrôle automatique du schéma de Silver. Limites : pas de contrôle d'accès, lignage au niveau des tables.
- **ACID dans le projet ?** Oui pour Hudi : chaque upsert est un commit atomique sur la timeline, les lecteurs voient le dernier commit terminé, la clé `job_id` + `updated_at` garantit l'unicité. Le Bronze, lui, est un dossier Parquet sans transactions de table.
- **SQL ou NoSQL ?** Spark SQL sur Parquet / Hudi (schéma fixe en Silver et Gold). Aucune base NoSQL ; on retrouve des idées NoSQL (messages clé-valeur JSON dans Kafka, JSON brut en Bronze, stockage objet).
- **Et le théorème CAP ?** Le déploiement est mono-nœud, donc le compromis n'est pas exercé. En production, Kafka avec réplication et `acks=all` favorise la cohérence.
- **SCD ?** Silver équivaut à un type 1 (la dernière version écrase la précédente par upsert). L'historique est conservé dans le Bronze et via le time travel Hudi. Pas de type 2 explicite.
- **Hudi ou Iceberg ?** Deux formats de table équivalents dans leur rôle ; le guide impose Hudi (upserts, requêtes incrémentales, historique).
- **Limites à reconnaître :** données simulées, pureté de clustering partiellement circulaire (métier déduit de l'intitulé), Silver relit tout le Bronze à chaque exécution, plateforme Docker complète à relancer après finalisation.

## Modifier le code devant le jury
Exemples demandés : ajouter une compétence (`skills_dictionary.py`, dictionnaire `SKILL_ALIASES`), changer le nombre de partitions (`docker-compose.yml`, service `kafka-init`), changer la fréquence du DAG (`schedule` dans `adia11_weekly_trends.py`), changer `k` (`k_candidates` dans `ml_pipeline.py`), passer Hudi en MOR (`HUDI_TABLE_TYPE`), ajouter une règle de qualité (`05_quality_check.py`, liste `rules`), changer le nom de l'expérience MLflow (`MLFLOW_EXPERIMENT_NAME`), ajouter une valeur de k testée (`k_candidates`) et la retrouver dans MLflow, ajouter une colonne au catalogue (`data_catalog.py`) puis relancer `pytest tests/test_governance.py`.
