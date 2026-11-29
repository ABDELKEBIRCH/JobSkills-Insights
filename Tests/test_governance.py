"""Tests de gouvernance : le catalogue de données (spark/jobs/data_catalog.py) doit rester cohérent
avec le code Spark réel, avec les chemins du Data Lake et avec la documentation générée.

Lancer :  pytest -q tests/test_governance.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark" / "jobs"))
sys.path.insert(0, str(ROOT / "tests"))

from pyspark.sql import SparkSession  # noqa: E402

import common  # noqa: E402
import data_catalog as catalog  # noqa: E402
from ml_pipeline import run_clustering  # noqa: E402
from test_pipeline_local import make_bronze  # noqa: E402  (réutilise le générateur de Bronze des tests existants)
from transforms import (OFFER_SCHEMA, SILVER_COLUMNS, build_gold, clean_offers, dedupe_latest,  # noqa: E402
                        invalid_rows, parse_bronze, to_silver)


@pytest.fixture(scope="module")
def datasets():
    """Exécute le vrai pipeline sur ~400 messages et renvoie le schéma réel de chaque jeu de données."""
    spark = (SparkSession.builder.master("local[2]").appName("adia11-tests-governance")
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
    bronze, _ = make_bronze(spark, n=400)
    valid, rejected_json = parse_bronze(bronze)
    clean = clean_offers(valid)
    silver = dedupe_latest(to_silver(clean.filter("is_valid"))).select(*SILVER_COLUMNS)
    gold = build_gold(silver)
    ml = run_clustering(silver, k_candidates=(3,))
    return {
        "bronze_offres": bronze, "silver_offres": silver,
        "silver_offres_rejets": rejected_json.unionByName(invalid_rows(clean)),
        "gold_skills_monthly": gold["skills_monthly"], "gold_category_monthly": gold["category_monthly"],
        "gold_skill_ranking": gold["skill_ranking"], "gold_skill_cooccurrence": gold["skill_cooccurrence"],
        "gold_kpis": gold["kpis"], "gold_job_clusters": ml["assigned"], "gold_cluster_summary": ml["summary"],
        "gold_cluster_metrics": ml["metrics"],
    }


def test_kafka_message_columns_match_json_schema():
    assert catalog.columns_of("kafka_offres") == [f.name for f in OFFER_SCHEMA.fields]


def test_silver_catalog_matches_silver_columns_in_order():
    assert catalog.columns_of("silver_offres") == SILVER_COLUMNS


# Colonnes ajoutées APRÈS les transformations pures, au moment de l'écriture :
#  - ingest_date : partition ajoutée par le job de streaming (Bronze) ;
#  - computed_at : horodatage de calcul ajouté par le job 04 (clusters et résumés).
WRITE_TIME_COLUMNS = {"bronze_offres": {"ingest_date"}, "gold_job_clusters": {"computed_at"},
                      "gold_cluster_summary": {"computed_at"}}


def test_catalog_matches_real_schemas_names_and_types(datasets):
    for name, df in datasets.items():
        ignore = WRITE_TIME_COLUMNS.get(name, set())
        missing, unexpected = catalog.check_columns(df.columns, name, ignore=ignore)
        assert (missing, unexpected) == ([], []), f"{name} : manquantes={missing} inattendues={unexpected}"
        declared = {c: t for c, (t, _d) in catalog.DATASETS[name]["columns"].items()}
        for field in df.schema.fields:
            if field.name in declared:
                assert declared[field.name] == field.dataType.simpleString(), \
                    f"{name}.{field.name} : catalogue={declared[field.name]} réel={field.dataType.simpleString()}"


def test_check_columns_reports_gaps():
    missing, unexpected = catalog.check_columns(["job_id", "title", "colonne_en_trop"], "silver_offres")
    assert "skills" in missing and "job_id" not in missing
    assert unexpected == ["colonne_en_trop"]
    assert catalog.check_columns(SILVER_COLUMNS, "silver_offres") == ([], [])


def test_paths_match_data_lake_layout():
    prefix = f"s3a://{common.BUCKET}/"
    assert prefix + catalog.DATASETS["bronze_offres"]["path"] == common.BRONZE_PATH
    assert prefix + catalog.DATASETS["silver_offres"]["path"] == common.SILVER_PATH
    assert prefix + catalog.DATASETS["silver_offres_rejets"]["path"] == common.REJECTS_PATH
    for key, path in common.GOLD_PATHS.items():
        assert prefix + catalog.DATASETS[f"gold_{key}"]["path"] == path


def test_hudi_keys_match_jobs():
    silver_job = (ROOT / "spark/jobs/02_bronze_to_silver_hudi.py").read_text(encoding="utf-8")
    meta = catalog.DATASETS["silver_offres"]
    assert f'key="{meta["key"]}"' in silver_job and f'precombine="{meta["precombine"]}"' in silver_job
    assert f'partition="{meta["partition"]}"' in silver_job


def test_lineage_references_only_known_datasets():
    for source, target in catalog.lineage_edges():
        assert source in catalog.DATASETS and target in catalog.DATASETS


def test_generated_documentation_is_up_to_date():
    doc = (ROOT / "docs" / "gouvernance_donnees.md").read_text(encoding="utf-8")
    assert catalog.render_markdown() in doc, \
        "docs/gouvernance_donnees.md est périmé : régénérer la partie catalogue avec data_catalog.py"
