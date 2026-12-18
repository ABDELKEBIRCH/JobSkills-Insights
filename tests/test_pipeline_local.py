"""Tests locaux de la logique Spark (sans Docker, sans MinIO, sans Hudi).

Lancer :  pip install pyspark==3.5.1 pytest && pytest -q tests/
Ou :      python tests/test_pipeline_local.py      (affiche un résumé chiffré)
"""
from __future__ import annotations

import json
import random
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark" / "jobs"))
sys.path.insert(0, str(ROOT / "producer"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from job_generator import JobGenerator, corrupt  # noqa: E402
from ml_pipeline import run_clustering  # noqa: E402
from transforms import (SILVER_COLUMNS, build_gold, clean_offers, dedupe_latest, invalid_rows,  # noqa: E402
                        parse_bronze, to_silver)

N_MESSAGES = 1500


@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("adia11-tests")
               .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
               .config("spark.driver.memory", "2g").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def make_bronze(spark, n=N_MESSAGES, corrupt_rate=0.01, seed=7):
    generator = JobGenerator(seed=seed)
    rng = random.Random(seed)
    rows, n_corrupt = [], 0
    for offset in range(n):
        offer, _ = generator.next_event(update_prob=0.10, duplicate_prob=0.04)
        payload = json.dumps(offer, ensure_ascii=False)
        if rng.random() < corrupt_rate:
            payload, n_corrupt = corrupt(payload, rng), n_corrupt + 1
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        rows.append((payload, offer["job_id"], "offres", offset % 3, offset, now, now))
    schema = ("raw_value string, kafka_key string, kafka_topic string, kafka_partition int, "
              "kafka_offset long, kafka_timestamp timestamp, ingested_at timestamp")
    return spark.createDataFrame(rows, schema), n_corrupt


@pytest.fixture(scope="session")
def pipeline(spark):
    bronze, n_corrupt = make_bronze(spark)
    valid, rejected = parse_bronze(bronze)
    clean = clean_offers(valid).cache()
    silver = dedupe_latest(to_silver(clean.filter("is_valid"))).select(*SILVER_COLUMNS).cache()
    rejects = rejected.unionByName(invalid_rows(clean)).cache()
    gold = build_gold(silver)
    return {"bronze": bronze, "silver": silver, "rejects": rejects, "gold": gold, "n_corrupt": n_corrupt}


def test_skill_extraction_boundaries(spark):
    from transforms import skills_column
    df = spark.createDataFrame([
        ("java and javascript developer",), ("postgresql and sql, python.",), ("c++ c# k8s",),
        ("tableau de bord pour la direction",), ("tableau software expert",),
    ], "text string").withColumn("skills", skills_column("text"))
    found = {r["text"]: set(r["skills"]) for r in df.collect()}
    assert found["java and javascript developer"] == {"java", "javascript"}
    assert found["postgresql and sql, python."] == {"postgresql", "sql", "python"}
    assert found["c++ c# k8s"] == {"c++", "c#", "kubernetes"}
    assert "tableau" not in found["tableau de bord pour la direction"]
    assert "tableau" in found["tableau software expert"]


def test_silver_is_deduplicated_and_clean(pipeline):
    silver = pipeline["silver"]
    assert silver.count() == silver.select("job_id").distinct().count()
    assert silver.filter(F.col("city").isNull() | F.col("title").isNull()).count() == 0
    assert silver.filter(F.col("posted_date").isNull()).count() == 0
    # la casse est normalisée : plus de titre ou de ville tout en majuscules
    assert silver.filter(F.col("city") == F.upper(F.col("city"))).filter("length(city) > 3").count() == 0


def test_malformed_messages_are_quarantined(pipeline):
    rejects = pipeline["rejects"]
    json_rejects = rejects.filter(F.col("motif") == "json_invalide").count()
    assert json_rejects == pipeline["n_corrupt"] > 0


def test_latest_version_wins(spark):
    rows = [("A", "Data Scientist", "x", "Rabat", "Maroc", "CDI", "Senior", "python sql", "2026-01-10",
             100.0, 200.0, "t", "2026-01-11T10:00:00+00:00", "new", 1),
            ("A", "Data Scientist", "x", "Rabat", "Maroc", "CDI", "Senior", "python sql docker", "2026-01-10",
             100.0, 200.0, "t", "2026-02-01T10:00:00+00:00", "update", 2),
            ("A", "Data Scientist", "x", "Rabat", "Maroc", "CDI", "Senior", "python", "2026-01-10",
             100.0, 200.0, "t", "2026-01-05T10:00:00+00:00", "new", 3)]  # arrive en retard, plus ancienne
    schema = ("job_id string, title string, company string, city string, country string, contract_type string, "
              "experience_level string, description string, posted_date string, salary_min double, "
              "salary_max double, source string, updated_at string, event_type string, source_offset long")
    df = spark.createDataFrame(rows, schema)
    out = dedupe_latest(to_silver(clean_offers(df))).collect()
    assert len(out) == 1 and "docker" in out[0]["skills"] and out[0]["event_type"] == "update"


def test_skills_are_detected(pipeline):
    silver = pipeline["silver"]
    ratio = silver.filter(F.col("n_skills") > 0).count() / silver.count()
    assert ratio > 0.95


def test_gold_tables(pipeline):
    gold = pipeline["gold"]
    for name in ["skills_monthly", "category_monthly", "skill_ranking", "skill_cooccurrence"]:
        df = gold[name]
        assert df.count() > 0
        assert df.count() == df.select("gold_key").distinct().count(), f"clé Gold non unique : {name}"
    top = [r["skill"] for r in gold["skills_monthly"].groupBy("skill").agg(F.sum("nb_offres").alias("n"))
           .orderBy(F.desc("n")).limit(5).collect()]
    assert "python" in top or "sql" in top
    kpis = gold["kpis"].first()
    assert kpis["total_offres"] == pipeline["silver"].count()


def purity(assigned) -> float:
    """Part des offres dont la catégorie est la catégorie dominante de leur cluster."""
    counts = assigned.groupBy("cluster", "job_category").count()
    best = counts.groupBy("cluster").agg(F.max("count").alias("m")).agg(F.sum("m")).first()[0]
    return best / assigned.count()


def test_clustering(pipeline):
    result = run_clustering(pipeline["silver"], k_candidates=(6, 8))
    assert result["best_k"] in (6, 8)
    assert -1 <= result["silhouette"] <= 1
    assert result["assigned"].count() == pipeline["silver"].count()
    assert result["summary"].count() == result["best_k"]
    # les clusters doivent suivre les métiers, pas le style de rédaction
    assert purity(result["assigned"]) > 0.6


if __name__ == "__main__":
    session = (SparkSession.builder.master("local[2]").appName("adia11-demo")
               .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
               .config("spark.driver.memory", "2g").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    bronze, n_corrupt = make_bronze(session, n=4000)
    valid, rejected = parse_bronze(bronze)
    clean = clean_offers(valid).cache()
    silver = dedupe_latest(to_silver(clean.filter("is_valid"))).select(*SILVER_COLUMNS).cache()
    rejects = rejected.unionByName(invalid_rows(clean)).cache()
    print(f"\nBronze={bronze.count()}  Silver(offres uniques)={silver.count()}  Rejets={rejects.count()} "
          f"(dont {n_corrupt} JSON corrompus)")
    gold = build_gold(silver)
    print("\n== Top 15 compétences ==")
    (gold["skills_monthly"].groupBy("skill").agg(F.sum("nb_offres").alias("nb_offres"))
     .orderBy(F.desc("nb_offres")).show(15, False))
    print("== Compétences en plus forte évolution (derniers mois) ==")
    last = gold["skill_ranking"].agg(F.max("posted_month")).first()[0]
    gold["skill_ranking"].filter(F.col("posted_month") == last).orderBy(F.desc("evolution_pts")).show(6, False)
    gold["skill_ranking"].filter(F.col("posted_month") == last).orderBy("evolution_pts").show(4, False)
    print("== KPIs ==")
    gold["kpis"].show(truncate=False)
    result = run_clustering(silver)
    print(f"== Clustering : k={result['best_k']} silhouette={result['silhouette']:.3f} "
          f"pureté={purity(result['assigned']):.3f} ==")
    result["metrics"].show()
    result["summary"].orderBy("cluster").show(20, False)
    session.stop()
