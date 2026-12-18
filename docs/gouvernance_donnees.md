---
title: "Gouvernance des données — ADIA-11"
subtitle: "Qualité, traçabilité, lignage, catalogue et schémas"
---

# Gouvernance des données

La gouvernance désigne l'ensemble des règles qui permettent de **faire confiance** aux données : savoir d'où elles viennent, ce qu'elles contiennent, si elles sont correctes et ce qui est écarté. Le projet applique une gouvernance **légère** : pas de plateforme dédiée (type Atlas ou DataHub), mais des mécanismes simples intégrés au code existant.

| Pilier | Ce que fait le projet | Où |
|---|---|---|
| **Qualité / validation** | 8 règles automatiques sur Silver : 4 critiques (qui **bloquent** le DAG avant Gold et ML) et 4 alertes | `spark/jobs/05_quality_check.py`, onglet « Qualité » du tableau de bord |
| **Gestion des rejets** | Messages illisibles ou sans champs obligatoires envoyés en quarantaine (`silver/offres_rejets`) avec le motif et l'offset Kafka ; rien n'est supprimé en silence | `02_bronze_to_silver_hudi.py` |
| **Traçabilité** | Bronze brut et immuable ; chaque offre Silver garde `source_offset` (position Kafka) ; chaque commit Hudi est horodaté (`_hoodie_commit_time`) et consultable (requête incrémentale, time travel) ; chaque entraînement ML est enregistré dans MLflow | Bronze, Hudi, `06_hudi_incremental_demo.py`, `tracking.py` |
| **Lignage** | Graphe source → Bronze → Silver → Gold → modèles, généré depuis le catalogue (ci-dessous) | `spark/jobs/data_catalog.py` |
| **Documentation et métadonnées** | Dictionnaire de données : couche, emplacement, format, clé, partition, rafraîchissement, description de chaque colonne | `data_catalog.py` → ce document |
| **Schémas** | Schéma JSON explicite à l'entrée (`transforms.OFFER_SCHEMA`) ; **règle de qualité « colonnes Silver conformes au catalogue »** ; un test vérifie que le catalogue reste cohérent avec le code | `05_quality_check.py`, `tests/test_governance.py` |

## Règles de qualité (Silver)

| Règle | Seuil | Gravité |
|---|---|---|
| Silver non vide | au moins 1 offre | critique |
| Doublons de `job_id` | 0 | critique |
| Titres nuls | 0 | critique |
| Dates de publication nulles | 0 | critique |
| % d'offres sans compétence détectée | 35 % | alerte |
| % de villes non précisées | 10 % | alerte |
| % de messages rejetés (quarantaine) | 5 % | alerte |
| Colonnes Silver non conformes au catalogue | 0 | alerte |

## Limites de cette gouvernance

- Pas de contrôle d'accès par utilisateur : les identifiants MinIO et Airflow sont ceux par défaut (cadre pédagogique).
- Le catalogue est un fichier Python maintenu avec le code (et vérifié par un test), pas un service interrogeable.
- Le lignage est au niveau des jeux de données, pas au niveau des colonnes.
- Pas de politique de rétention automatique (le nettoyage des anciennes versions Hudi garde la valeur par défaut de Hudi : le time travel ne remonte donc pas indéfiniment).

*Les sections suivantes sont **générées** par `python spark/jobs/data_catalog.py` : ne pas les modifier à la main (un test vérifie qu'elles sont à jour).*

## Graphe de lignage (d'où viennent les données)

```mermaid
flowchart LR
    kafka_offres --> bronze_offres
    bronze_offres --> silver_offres
    bronze_offres --> silver_offres_rejets
    silver_offres --> gold_skills_monthly
    silver_offres --> gold_category_monthly
    silver_offres --> gold_skill_ranking
    silver_offres --> gold_skill_cooccurrence
    silver_offres --> gold_job_clusters
    gold_job_clusters --> gold_cluster_summary
    silver_offres --> gold_kpis
    silver_offres --> gold_cluster_metrics
    silver_offres --> gold_quality_report
    silver_offres_rejets --> gold_quality_report
    silver_offres --> ml_models
```

## Catalogue : jeux de données

| Jeu de données | Couche | Emplacement | Format | Produit par | Rafraîchissement |
|---|---|---|---|---|---|
| `kafka_offres` | Source (Kafka) | `topic « offres » (3 partitions, clé = job_id)` | JSON (un message = une version d'offre) | producer/producer.py (+ job_generator.py ou rejeu d'un CSV Kaggle) | continu (3 messages/s après un backfill de 4 000 offres) |
| `bronze_offres` | Bronze | `bronze/offres` | Parquet, partitionné par ingest_date | spark/jobs/01_stream_kafka_to_bronze.py (Structured Streaming, micro-batchs de 30 s) | continu |
| `silver_offres` | Silver | `silver/offres` | Table Hudi Copy-on-Write | spark/jobs/02_bronze_to_silver_hudi.py (transformations : transforms.py) | hebdomadaire (DAG Airflow adia11_weekly_trends) |
| `silver_offres_rejets` | Silver (quarantaine) | `silver/offres_rejets` | Parquet (réécrit à chaque exécution) | spark/jobs/02_bronze_to_silver_hudi.py | hebdomadaire |
| `gold_skills_monthly` | Gold | `gold/skills_monthly` | Table Hudi (+ copie Parquet gold_export/) | spark/jobs/03_silver_to_gold_hudi.py (Spark SQL : transforms.build_gold) | hebdomadaire |
| `gold_category_monthly` | Gold | `gold/category_monthly` | Table Hudi (+ copie Parquet gold_export/) | spark/jobs/03_silver_to_gold_hudi.py | hebdomadaire |
| `gold_skill_ranking` | Gold | `gold/skill_ranking` | Table Hudi (+ copie Parquet gold_export/) | spark/jobs/03_silver_to_gold_hudi.py (RANK() et LAG()) | hebdomadaire |
| `gold_skill_cooccurrence` | Gold | `gold/skill_cooccurrence` | Table Hudi (+ copie Parquet gold_export/) | spark/jobs/03_silver_to_gold_hudi.py (auto-jointure) | hebdomadaire |
| `gold_job_clusters` | Gold (ML) | `gold/job_clusters` | Table Hudi (+ copie Parquet gold_export/) | spark/jobs/04_ml_job_clusters.py (ml_pipeline.run_clustering : Word2Vec + KMeans) | hebdomadaire |
| `gold_cluster_summary` | Gold (ML) | `gold/cluster_summary` | Table Hudi (+ copie Parquet gold_export/) | spark/jobs/04_ml_job_clusters.py | hebdomadaire |
| `gold_kpis` | Gold (export Parquet) | `gold_export/kpis` | Parquet (copie à plat, sans table Hudi) | spark/jobs/03_silver_to_gold_hudi.py | hebdomadaire |
| `gold_cluster_metrics` | Gold (export Parquet) | `gold_export/cluster_metrics` | Parquet | spark/jobs/04_ml_job_clusters.py (et suivi MLflow : tracking.py) | hebdomadaire |
| `gold_quality_report` | Qualité (export Parquet) | `gold_export/quality_report` | Parquet | spark/jobs/05_quality_check.py | hebdomadaire (avant le calcul du Gold) |
| `ml_models` | Modèles (MinIO + MLflow) | `models/w2v_pipeline et models/kmeans (copie dans s3://datalake/mlflow/ si MLflow est actif)` | Modèles Spark MLlib sauvegardés | spark/jobs/04_ml_job_clusters.py ; suivi des expériences : spark/jobs/tracking.py | hebdomadaire |

## Dictionnaire de données : colonnes

### `kafka_offres` : Source (Kafka)

Flux d'offres d'emploi : offres neuves, mises à jour (même job_id, updated_at plus récent), doublons exacts et quelques messages corrompus (0,5 %).

| Colonne | Type | Signification |
|---|---|---|
| `job_id` | `string` | Identifiant de l'offre (clé de message Kafka) |
| `title` | `string` | Intitulé du poste, tel que publié (casse et espaces non normalisés) |
| `company` | `string` | Entreprise |
| `city` | `string` | Ville (peut être absente) |
| `country` | `string` | Pays |
| `contract_type` | `string` | Type de contrat (CDI, CDD, Stage...) |
| `experience_level` | `string` | Niveau d'expérience demandé |
| `description` | `string` | Texte de l'offre (peut contenir du HTML) |
| `posted_date` | `string` | Date de publication AAAA-MM-JJ |
| `salary_min` | `double` | Salaire annuel minimum annoncé (peut être absent ou 0) |
| `salary_max` | `double` | Salaire annuel maximum annoncé (peut être absent ou 0) |
| `source` | `string` | Site d'origine de l'offre |
| `updated_at` | `string` | Date de dernière modification (ISO 8601) : sert à choisir la version la plus récente |
| `event_type` | `string` | new ou update |

### `bronze_offres` : Bronze

Messages Kafka conservés BRUTS (JSON non modifié) avec leurs métadonnées : permet de tout rejouer si une règle de nettoyage change.

*construit à partir de `kafka_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `raw_value` | `string` | Message JSON brut, non modifié |
| `kafka_key` | `string` | Clé du message Kafka (job_id) |
| `kafka_topic` | `string` | Topic Kafka d'origine |
| `kafka_partition` | `int` | Partition Kafka |
| `kafka_offset` | `bigint` | Position du message dans la partition (traçabilité) |
| `kafka_timestamp` | `timestamp` | Horodatage de réception par Kafka |
| `ingested_at` | `timestamp` | Horodatage d'écriture dans le Bronze |
| `ingest_date` | `date` | Date d'ingestion (colonne de partition, ajoutée par le job de streaming) |

### `silver_offres` : Silver

Une ligne par offre (dernière version) : texte nettoyé, compétences extraites, métier classé. Upsert Hudi : rejouer le job ne crée jamais de doublon.

*clé : `job_id` · précombinaison : `updated_at` · partition : `posted_month` · construit à partir de `bronze_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `job_id` | `string` | Identifiant unique de l'offre (clé Hudi) |
| `title` | `string` | Intitulé normalisé (casse, espaces) |
| `job_category` | `string` | Métier (8 catégories + Autre) déduit de l'intitulé |
| `company` | `string` | Entreprise (« Inconnue » si absente) |
| `city` | `string` | Ville normalisée (« Non précisée » si absente) |
| `country` | `string` | Pays normalisé (« Inconnu » si absent) |
| `contract_type` | `string` | Contrat normalisé (CDI, CDD, ...) |
| `experience_level` | `string` | Niveau d'expérience normalisé |
| `description` | `string` | Description en minuscules, sans HTML ni espaces multiples |
| `skills` | `array<string>` | Compétences détectées (dictionnaire de ~70 compétences) |
| `n_skills` | `int` | Nombre de compétences détectées |
| `salary_min` | `double` | Salaire minimum (NULL si absent ou <= 0) |
| `salary_max` | `double` | Salaire maximum (NULL si absent ou <= 0) |
| `salary_avg` | `double` | Salaire moyen (NULL si min ou max absent) |
| `posted_date` | `date` | Date de publication |
| `posted_month` | `string` | Mois de publication AAAA-MM (colonne de partition) |
| `source` | `string` | Site d'origine |
| `event_type` | `string` | new ou update (dernière version retenue) |
| `updated_at` | `timestamp` | Date de la version retenue (champ de précombinaison) |
| `source_offset` | `bigint` | Offset Kafka de la version retenue : lien de traçabilité vers le Bronze |

### `silver_offres_rejets` : Silver (quarantaine)

Messages écartés : JSON illisible ou champs obligatoires manquants. Rien n'est supprimé en silence.

*construit à partir de `bronze_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `motif` | `string` | json_invalide ou champs_obligatoires_manquants |
| `contenu` | `string` | Message brut ou résumé JSON (job_id, titre, date) |
| `kafka_offset` | `bigint` | Offset Kafka : retrouver le message dans le Bronze |

### `gold_skills_monthly` : Gold

Compétence x métier x ville x mois : nombre d'offres et salaire moyen (livrable demandé par le sujet).

*clé : `gold_key` · précombinaison : `computed_at` · partition : `posted_month` · construit à partir de `silver_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `skill` | `string` | Compétence |
| `job_category` | `string` | Métier |
| `city` | `string` | Ville |
| `posted_month` | `string` | Mois AAAA-MM |
| `nb_offres` | `bigint` | Offres distinctes citant la compétence |
| `salaire_moyen` | `double` | Salaire moyen annoncé |
| `gold_key` | `string` | Clé composite skill|job_category|city|posted_month |
| `computed_at` | `timestamp` | Date de calcul de la ligne (champ de précombinaison Hudi) |

### `gold_category_monthly` : Gold

Métier x ville x mois : volume d'offres et salaire moyen.

*clé : `gold_key` · précombinaison : `computed_at` · partition : `posted_month` · construit à partir de `silver_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `job_category` | `string` | Métier |
| `city` | `string` | Ville |
| `posted_month` | `string` | Mois AAAA-MM |
| `nb_offres` | `bigint` | Nombre d'offres |
| `salaire_moyen` | `double` | Salaire moyen annoncé |
| `gold_key` | `string` | Clé composite job_category|city|posted_month |
| `computed_at` | `timestamp` | Date de calcul de la ligne (champ de précombinaison Hudi) |

### `gold_skill_ranking` : Gold

Classement mensuel des compétences, part des offres et évolution en points par rapport au mois précédent.

*clé : `gold_key` · précombinaison : `computed_at` · partition : `posted_month` · construit à partir de `silver_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `posted_month` | `string` | Mois AAAA-MM |
| `skill` | `string` | Compétence |
| `nb_offres` | `bigint` | Offres citant la compétence ce mois-ci |
| `total_offres` | `bigint` | Offres du mois |
| `part_pct` | `double` | Part des offres du mois citant la compétence (%) |
| `rang` | `int` | Rang du mois (RANK sur nb_offres) |
| `part_pct_precedent` | `double` | Part du mois précédent (LAG) |
| `evolution_pts` | `double` | Variation en points de pourcentage |
| `gold_key` | `string` | Clé composite posted_month|skill |
| `computed_at` | `timestamp` | Date de calcul de la ligne (champ de précombinaison Hudi) |

### `gold_skill_cooccurrence` : Gold

Paires de compétences demandées ensemble (au moins 3 offres).

*clé : `gold_key` · précombinaison : `computed_at` · construit à partir de `silver_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `skill_a` | `string` | Première compétence (ordre alphabétique) |
| `skill_b` | `string` | Seconde compétence |
| `nb_offres` | `bigint` | Offres citant les deux compétences |
| `gold_key` | `string` | Clé composite skill_a|skill_b |
| `computed_at` | `timestamp` | Date de calcul de la ligne (champ de précombinaison Hudi) |

### `gold_job_clusters` : Gold (ML)

Cluster attribué à chaque offre (regroupement des métiers proches).

*clé : `job_id` · précombinaison : `computed_at` · construit à partir de `silver_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `job_id` | `string` | Identifiant de l'offre (clé Hudi) |
| `title` | `string` | Intitulé |
| `job_category` | `string` | Métier déduit de l'intitulé (règles) |
| `city` | `string` | Ville |
| `posted_month` | `string` | Mois AAAA-MM |
| `skills` | `array<string>` | Compétences détectées |
| `cluster` | `int` | Numéro de cluster KMeans |
| `computed_at` | `timestamp` | Date de calcul de la ligne (champ de précombinaison Hudi) |

### `gold_cluster_summary` : Gold (ML)

Résumé de chaque cluster : taille, métier dominant, compétences les plus fréquentes.

*clé : `cluster` · précombinaison : `computed_at` · construit à partir de `gold_job_clusters`*

| Colonne | Type | Signification |
|---|---|---|
| `cluster` | `int` | Numéro de cluster (clé Hudi) |
| `nb_offres` | `bigint` | Offres dans le cluster |
| `categorie_dominante` | `string` | Métier le plus fréquent du cluster |
| `top_competences` | `string` | Les 8 compétences les plus fréquentes |
| `label` | `string` | Libellé affiché dans le tableau de bord |
| `computed_at` | `timestamp` | Date de calcul de la ligne (champ de précombinaison Hudi) |

### `gold_kpis` : Gold (export Parquet)

Indicateurs globaux affichés en tête du tableau de bord.

*construit à partir de `silver_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `competences_par_offre` | `double` | Nombre moyen de compétences par offre |
| `derniere_offre` | `date` | Date de publication la plus récente |
| `nb_competences` | `bigint` | Compétences distinctes détectées |
| `nb_entreprises` | `bigint` | Entreprises distinctes |
| `nb_villes` | `bigint` | Villes distinctes |
| `premiere_offre` | `date` | Date de publication la plus ancienne |
| `total_offres` | `bigint` | Offres distinctes |
| `calcule_le` | `timestamp` | Date de calcul |

### `gold_cluster_metrics` : Gold (export Parquet)

Coefficient de silhouette pour chaque k testé ; le k retenu est le meilleur.

*construit à partir de `silver_offres`*

| Colonne | Type | Signification |
|---|---|---|
| `k` | `int` | Nombre de clusters testé |
| `silhouette` | `double` | Coefficient de silhouette (distance cosinus) |
| `retenu` | `boolean` | Vrai pour le k choisi |

### `gold_quality_report` : Qualité (export Parquet)

Résultat de chaque règle de qualité (critique = bloque le DAG, alerte = signalée seulement).

*construit à partir de `silver_offres`, `silver_offres_rejets`*

| Colonne | Type | Signification |
|---|---|---|
| `regle` | `string` | Nom de la règle |
| `valeur` | `double` | Valeur mesurée |
| `seuil` | `double` | Seuil accepté |
| `gravite` | `string` | critique ou alerte |
| `statut` | `string` | OK ou KO |
| `calcule_le` | `timestamp` | Date du contrôle |

### `ml_models` : Modèles (MinIO + MLflow)

Pipeline de préparation (Tokenizer, StopWords, Word2Vec, Normalizer) et modèle KMeans. Paramètres, métriques et artefacts de chaque entraînement : interface MLflow.

*construit à partir de `silver_offres`*

