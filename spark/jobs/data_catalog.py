"""Catalogue de données ADIA-11 : dictionnaire des jeux de données, lignage et contrôle de schéma.

Gouvernance « légère » : un seul fichier Python, sans plateforme supplémentaire, qui répond à
quatre questions que le jury peut poser :

  1. QUELLES données existent ?       -> DATASETS (couche, chemin, format, clé, partition, description)
  2. D'où viennent-elles ?            -> « inputs » et « produced_by » (lignage, graphe Mermaid généré)
  3. Que contient chaque colonne ?    -> « columns » (type + signification)
  4. Le schéma réel est-il conforme ? -> check_columns(), utilisée par 05_quality_check.py

Ce module est en Python pur (aucun import Spark) : on peut l'exécuter n'importe où.
La documentation docs/gouvernance_donnees.md est GÉNÉRÉE depuis ce catalogue :

    python spark/jobs/data_catalog.py          # affiche le Markdown (dictionnaire + lignage)

Un test (tests/test_governance.py) vérifie que le catalogue, le code Spark et la documentation
restent cohérents : si une colonne change dans le code sans mise à jour ici, le test échoue.
"""
from __future__ import annotations

# Nom de colonne -> (type Spark, signification). L'ordre des colonnes est conservé (dict Python).
Columns = dict[str, tuple[str, str]]

# Colonnes techniques ajoutées par les jobs (précombinaison Hudi, horodatage de calcul) : utiles à documenter.
_COMPUTED_AT: Columns = {"computed_at": ("timestamp", "Date de calcul de la ligne (champ de précombinaison Hudi)")}

DATASETS: dict[str, dict] = {
    # ------------------------------------------------------------------ Source
    "kafka_offres": {
        "layer": "Source (Kafka)",
        "path": "topic « offres » (3 partitions, clé = job_id)",
        "format": "JSON (un message = une version d'offre)",
        "produced_by": "producer/producer.py (+ job_generator.py ou rejeu d'un CSV Kaggle)",
        "inputs": [],
        "refresh": "continu (3 messages/s après un backfill de 4 000 offres)",
        "description": "Flux d'offres d'emploi : offres neuves, mises à jour (même job_id, updated_at plus récent), "
                       "doublons exacts et quelques messages corrompus (0,5 %).",
        "columns": {
            "job_id": ("string", "Identifiant de l'offre (clé de message Kafka)"),
            "title": ("string", "Intitulé du poste, tel que publié (casse et espaces non normalisés)"),
            "company": ("string", "Entreprise"),
            "city": ("string", "Ville (peut être absente)"),
            "country": ("string", "Pays"),
            "contract_type": ("string", "Type de contrat (CDI, CDD, Stage...)"),
            "experience_level": ("string", "Niveau d'expérience demandé"),
            "description": ("string", "Texte de l'offre (peut contenir du HTML)"),
            "posted_date": ("string", "Date de publication AAAA-MM-JJ"),
            "salary_min": ("double", "Salaire annuel minimum annoncé (peut être absent ou 0)"),
            "salary_max": ("double", "Salaire annuel maximum annoncé (peut être absent ou 0)"),
            "source": ("string", "Site d'origine de l'offre"),
            "updated_at": ("string", "Date de dernière modification (ISO 8601) : sert à choisir la version la plus récente"),
            "event_type": ("string", "new ou update"),
        },
    },
    # ------------------------------------------------------------------ Bronze
    "bronze_offres": {
        "layer": "Bronze",
        "path": "bronze/offres",
        "format": "Parquet, partitionné par ingest_date",
        "produced_by": "spark/jobs/01_stream_kafka_to_bronze.py (Structured Streaming, micro-batchs de 30 s)",
        "inputs": ["kafka_offres"],
        "refresh": "continu",
        "description": "Messages Kafka conservés BRUTS (JSON non modifié) avec leurs métadonnées : "
                       "permet de tout rejouer si une règle de nettoyage change.",
        "columns": {
            "raw_value": ("string", "Message JSON brut, non modifié"),
            "kafka_key": ("string", "Clé du message Kafka (job_id)"),
            "kafka_topic": ("string", "Topic Kafka d'origine"),
            "kafka_partition": ("int", "Partition Kafka"),
            "kafka_offset": ("bigint", "Position du message dans la partition (traçabilité)"),
            "kafka_timestamp": ("timestamp", "Horodatage de réception par Kafka"),
            "ingested_at": ("timestamp", "Horodatage d'écriture dans le Bronze"),
            "ingest_date": ("date", "Date d'ingestion (colonne de partition, ajoutée par le job de streaming)"),
        },
    },
    # ------------------------------------------------------------------ Silver
    "silver_offres": {
        "layer": "Silver",
        "path": "silver/offres",
        "format": "Table Hudi Copy-on-Write",
        "key": "job_id",
        "precombine": "updated_at",
        "partition": "posted_month",
        "produced_by": "spark/jobs/02_bronze_to_silver_hudi.py (transformations : transforms.py)",
        "inputs": ["bronze_offres"],
        "refresh": "hebdomadaire (DAG Airflow adia11_weekly_trends)",
        "description": "Une ligne par offre (dernière version) : texte nettoyé, compétences extraites, métier classé. "
                       "Upsert Hudi : rejouer le job ne crée jamais de doublon.",
        "columns": {
            "job_id": ("string", "Identifiant unique de l'offre (clé Hudi)"),
            "title": ("string", "Intitulé normalisé (casse, espaces)"),
            "job_category": ("string", "Métier (8 catégories + Autre) déduit de l'intitulé"),
            "company": ("string", "Entreprise (« Inconnue » si absente)"),
            "city": ("string", "Ville normalisée (« Non précisée » si absente)"),
            "country": ("string", "Pays normalisé (« Inconnu » si absent)"),
            "contract_type": ("string", "Contrat normalisé (CDI, CDD, ...)"),
            "experience_level": ("string", "Niveau d'expérience normalisé"),
            "description": ("string", "Description en minuscules, sans HTML ni espaces multiples"),
            "skills": ("array<string>", "Compétences détectées (dictionnaire de ~70 compétences)"),
            "n_skills": ("int", "Nombre de compétences détectées"),
            "salary_min": ("double", "Salaire minimum (NULL si absent ou <= 0)"),
            "salary_max": ("double", "Salaire maximum (NULL si absent ou <= 0)"),
            "salary_avg": ("double", "Salaire moyen (NULL si min ou max absent)"),
            "posted_date": ("date", "Date de publication"),
            "posted_month": ("string", "Mois de publication AAAA-MM (colonne de partition)"),
            "source": ("string", "Site d'origine"),
            "event_type": ("string", "new ou update (dernière version retenue)"),
            "updated_at": ("timestamp", "Date de la version retenue (champ de précombinaison)"),
            "source_offset": ("bigint", "Offset Kafka de la version retenue : lien de traçabilité vers le Bronze"),
        },
    },
    "silver_offres_rejets": {
        "layer": "Silver (quarantaine)",
        "path": "silver/offres_rejets",
        "format": "Parquet (réécrit à chaque exécution)",
        "produced_by": "spark/jobs/02_bronze_to_silver_hudi.py",
        "inputs": ["bronze_offres"],
        "refresh": "hebdomadaire",
        "description": "Messages écartés : JSON illisible ou champs obligatoires manquants. Rien n'est supprimé en silence.",
        "columns": {
            "motif": ("string", "json_invalide ou champs_obligatoires_manquants"),
            "contenu": ("string", "Message brut ou résumé JSON (job_id, titre, date)"),
            "kafka_offset": ("bigint", "Offset Kafka : retrouver le message dans le Bronze"),
        },
    },
    # ------------------------------------------------------------------ Gold
    "gold_skills_monthly": {
        "layer": "Gold",
        "path": "gold/skills_monthly",
        "format": "Table Hudi (+ copie Parquet gold_export/)",
        "key": "gold_key",
        "precombine": "computed_at",
        "partition": "posted_month",
        "produced_by": "spark/jobs/03_silver_to_gold_hudi.py (Spark SQL : transforms.build_gold)",
        "inputs": ["silver_offres"],
        "refresh": "hebdomadaire",
        "description": "Compétence x métier x ville x mois : nombre d'offres et salaire moyen (livrable demandé par le sujet).",
        "columns": {
            "skill": ("string", "Compétence"),
            "job_category": ("string", "Métier"),
            "city": ("string", "Ville"),
            "posted_month": ("string", "Mois AAAA-MM"),
            "nb_offres": ("bigint", "Offres distinctes citant la compétence"),
            "salaire_moyen": ("double", "Salaire moyen annoncé"),
            "gold_key": ("string", "Clé composite skill|job_category|city|posted_month"),
            **_COMPUTED_AT,
        },
    },
    "gold_category_monthly": {
        "layer": "Gold",
        "path": "gold/category_monthly",
        "format": "Table Hudi (+ copie Parquet gold_export/)",
        "key": "gold_key",
        "precombine": "computed_at",
        "partition": "posted_month",
        "produced_by": "spark/jobs/03_silver_to_gold_hudi.py",
        "inputs": ["silver_offres"],
        "refresh": "hebdomadaire",
        "description": "Métier x ville x mois : volume d'offres et salaire moyen.",
        "columns": {
            "job_category": ("string", "Métier"),
            "city": ("string", "Ville"),
            "posted_month": ("string", "Mois AAAA-MM"),
            "nb_offres": ("bigint", "Nombre d'offres"),
            "salaire_moyen": ("double", "Salaire moyen annoncé"),
            "gold_key": ("string", "Clé composite job_category|city|posted_month"),
            **_COMPUTED_AT,
        },
    },
    "gold_skill_ranking": {
        "layer": "Gold",
        "path": "gold/skill_ranking",
        "format": "Table Hudi (+ copie Parquet gold_export/)",
        "key": "gold_key",
        "precombine": "computed_at",
        "partition": "posted_month",
        "produced_by": "spark/jobs/03_silver_to_gold_hudi.py (RANK() et LAG())",
        "inputs": ["silver_offres"],
        "refresh": "hebdomadaire",
        "description": "Classement mensuel des compétences, part des offres et évolution en points par rapport au mois précédent.",
        "columns": {
            "posted_month": ("string", "Mois AAAA-MM"),
            "skill": ("string", "Compétence"),
            "nb_offres": ("bigint", "Offres citant la compétence ce mois-ci"),
            "total_offres": ("bigint", "Offres du mois"),
            "part_pct": ("double", "Part des offres du mois citant la compétence (%)"),
            "rang": ("int", "Rang du mois (RANK sur nb_offres)"),
            "part_pct_precedent": ("double", "Part du mois précédent (LAG)"),
            "evolution_pts": ("double", "Variation en points de pourcentage"),
            "gold_key": ("string", "Clé composite posted_month|skill"),
            **_COMPUTED_AT,
        },
    },
    "gold_skill_cooccurrence": {
        "layer": "Gold",
        "path": "gold/skill_cooccurrence",
        "format": "Table Hudi (+ copie Parquet gold_export/)",
        "key": "gold_key",
        "precombine": "computed_at",
        "produced_by": "spark/jobs/03_silver_to_gold_hudi.py (auto-jointure)",
        "inputs": ["silver_offres"],
        "refresh": "hebdomadaire",
        "description": "Paires de compétences demandées ensemble (au moins 3 offres).",
        "columns": {
            "skill_a": ("string", "Première compétence (ordre alphabétique)"),
            "skill_b": ("string", "Seconde compétence"),
            "nb_offres": ("bigint", "Offres citant les deux compétences"),
            "gold_key": ("string", "Clé composite skill_a|skill_b"),
            **_COMPUTED_AT,
        },
    },
    "gold_job_clusters": {
        "layer": "Gold (ML)",
        "path": "gold/job_clusters",
        "format": "Table Hudi (+ copie Parquet gold_export/)",
        "key": "job_id",
        "precombine": "computed_at",
        "produced_by": "spark/jobs/04_ml_job_clusters.py (ml_pipeline.run_clustering : Word2Vec + KMeans)",
        "inputs": ["silver_offres"],
        "refresh": "hebdomadaire",
        "description": "Cluster attribué à chaque offre (regroupement des métiers proches).",
        "columns": {
            "job_id": ("string", "Identifiant de l'offre (clé Hudi)"),
            "title": ("string", "Intitulé"),
            "job_category": ("string", "Métier déduit de l'intitulé (règles)"),
            "city": ("string", "Ville"),
            "posted_month": ("string", "Mois AAAA-MM"),
            "skills": ("array<string>", "Compétences détectées"),
            "cluster": ("int", "Numéro de cluster KMeans"),
            **_COMPUTED_AT,
        },
    },
    "gold_cluster_summary": {
        "layer": "Gold (ML)",
        "path": "gold/cluster_summary",
        "format": "Table Hudi (+ copie Parquet gold_export/)",
        "key": "cluster",
        "precombine": "computed_at",
        "produced_by": "spark/jobs/04_ml_job_clusters.py",
        "inputs": ["gold_job_clusters"],
        "refresh": "hebdomadaire",
        "description": "Résumé de chaque cluster : taille, métier dominant, compétences les plus fréquentes.",
        "columns": {
            "cluster": ("int", "Numéro de cluster (clé Hudi)"),
            "nb_offres": ("bigint", "Offres dans le cluster"),
            "categorie_dominante": ("string", "Métier le plus fréquent du cluster"),
            "top_competences": ("string", "Les 8 compétences les plus fréquentes"),
            "label": ("string", "Libellé affiché dans le tableau de bord"),
            **_COMPUTED_AT,
        },
    },
    # ------------------------------------------------------------------ Exports sans table Hudi
    "gold_kpis": {
        "layer": "Gold (export Parquet)",
        "path": "gold_export/kpis",
        "format": "Parquet (copie à plat, sans table Hudi)",
        "produced_by": "spark/jobs/03_silver_to_gold_hudi.py",
        "inputs": ["silver_offres"],
        "refresh": "hebdomadaire",
        "description": "Indicateurs globaux affichés en tête du tableau de bord.",
        "columns": {
            "competences_par_offre": ("double", "Nombre moyen de compétences par offre"),
            "derniere_offre": ("date", "Date de publication la plus récente"),
            "nb_competences": ("bigint", "Compétences distinctes détectées"),
            "nb_entreprises": ("bigint", "Entreprises distinctes"),
            "nb_villes": ("bigint", "Villes distinctes"),
            "premiere_offre": ("date", "Date de publication la plus ancienne"),
            "total_offres": ("bigint", "Offres distinctes"),
            "calcule_le": ("timestamp", "Date de calcul"),
        },
    },
    "gold_cluster_metrics": {
        "layer": "Gold (export Parquet)",
        "path": "gold_export/cluster_metrics",
        "format": "Parquet",
        "produced_by": "spark/jobs/04_ml_job_clusters.py (et suivi MLflow : tracking.py)",
        "inputs": ["silver_offres"],
        "refresh": "hebdomadaire",
        "description": "Coefficient de silhouette pour chaque k testé ; le k retenu est le meilleur.",
        "columns": {
            "k": ("int", "Nombre de clusters testé"),
            "silhouette": ("double", "Coefficient de silhouette (distance cosinus)"),
            "retenu": ("boolean", "Vrai pour le k choisi"),
        },
    },
    "gold_quality_report": {
        "layer": "Qualité (export Parquet)",
        "path": "gold_export/quality_report",
        "format": "Parquet",
        "produced_by": "spark/jobs/05_quality_check.py",
        "inputs": ["silver_offres", "silver_offres_rejets"],
        "refresh": "hebdomadaire (avant le calcul du Gold)",
        "description": "Résultat de chaque règle de qualité (critique = bloque le DAG, alerte = signalée seulement).",
        "columns": {
            "regle": ("string", "Nom de la règle"),
            "valeur": ("double", "Valeur mesurée"),
            "seuil": ("double", "Seuil accepté"),
            "gravite": ("string", "critique ou alerte"),
            "statut": ("string", "OK ou KO"),
            "calcule_le": ("timestamp", "Date du contrôle"),
        },
    },
    # ------------------------------------------------------------------ Modèles
    "ml_models": {
        "layer": "Modèles (MinIO + MLflow)",
        "path": "models/w2v_pipeline et models/kmeans (copie dans s3://datalake/mlflow/ si MLflow est actif)",
        "format": "Modèles Spark MLlib sauvegardés",
        "produced_by": "spark/jobs/04_ml_job_clusters.py ; suivi des expériences : spark/jobs/tracking.py",
        "inputs": ["silver_offres"],
        "refresh": "hebdomadaire",
        "description": "Pipeline de préparation (Tokenizer, StopWords, Word2Vec, Normalizer) et modèle KMeans. "
                       "Paramètres, métriques et artefacts de chaque entraînement : interface MLflow.",
        "columns": {},
    },
}


def columns_of(dataset: str) -> list[str]:
    """Noms de colonnes déclarés pour un jeu de données, dans l'ordre."""
    return list(DATASETS[dataset]["columns"])


def check_columns(actual_columns, dataset: str, ignore=()) -> tuple[list[str], list[str]]:
    """Compare les colonnes réelles d'un DataFrame au catalogue. Renvoie (manquantes, inattendues).

    ``actual_columns`` : par exemple ``df.columns``.
    ``ignore``         : colonnes à ne pas comparer (ex. colonne de partition absente d'un DataFrame de test).
    Les listes vides signifient « schéma conforme ».
    """
    declared = set(columns_of(dataset)) - set(ignore)
    actual = set(actual_columns) - set(ignore)
    return sorted(declared - actual), sorted(actual - declared)


def lineage_edges() -> list[tuple[str, str]]:
    """Arêtes du graphe de lignage : (jeu de données source, jeu de données produit)."""
    return [(source, name) for name, meta in DATASETS.items() for source in meta["inputs"]]


def render_markdown() -> str:
    """Génère le dictionnaire de données et le graphe de lignage au format Markdown (docs/gouvernance_donnees.md)."""
    out: list[str] = []
    out.append("## Graphe de lignage (d'où viennent les données)\n")
    out.append("```mermaid\nflowchart LR")
    for source, target in lineage_edges():
        out.append(f"    {source} --> {target}")
    out.append("```\n")
    out.append("## Catalogue : jeux de données\n")
    out.append("| Jeu de données | Couche | Emplacement | Format | Produit par | Rafraîchissement |")
    out.append("|---|---|---|---|---|---|")
    for name, meta in DATASETS.items():
        out.append(f"| `{name}` | {meta['layer']} | `{meta['path']}` | {meta['format']} | "
                   f"{meta['produced_by']} | {meta['refresh']} |")
    out.append("")
    out.append("## Dictionnaire de données : colonnes\n")
    for name, meta in DATASETS.items():
        out.append(f"### `{name}` : {meta['layer']}\n")
        out.append(f"{meta['description']}\n")
        details = [f"{label} `{meta[field]}`" for field, label in
                   (("key", "clé :"), ("precombine", "précombinaison :"), ("partition", "partition :")) if field in meta]
        if meta["inputs"]:
            details.append("construit à partir de " + ", ".join(f"`{i}`" for i in meta["inputs"]))
        if details:
            out.append("*" + " · ".join(details) + "*\n")
        if meta["columns"]:
            out.append("| Colonne | Type | Signification |")
            out.append("|---|---|---|")
            for column, (dtype, text) in meta["columns"].items():
                out.append(f"| `{column}` | `{dtype}` | {text} |")
            out.append("")
    return "\n".join(out)


if __name__ == "__main__":
    print(render_markdown())
