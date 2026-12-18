"""Silver -> Gold : agrégats Spark SQL écrits en tables Hudi + copies Parquet pour le tableau de bord.

Tables Gold :
  skills_monthly      compétence x métier x ville x mois (nombre d'offres, salaire moyen)
  category_monthly    métier x ville x mois
  skill_ranking       classement mensuel des compétences, part des offres, évolution en points
  skill_cooccurrence  paires de compétences demandées ensemble
  kpis                indicateurs globaux (copie Parquet uniquement)
"""
from common import (EXPORT_PATH, GOLD_PATHS, SILVER_PATH, export_parquet, get_spark, read_hudi, write_hudi)
from transforms import build_gold

# table -> (colonne de partition ou None)
PARTITIONS = {
    "skills_monthly": "posted_month",
    "category_monthly": "posted_month",
    "skill_ranking": "posted_month",
    "skill_cooccurrence": None,
}


def main() -> None:
    spark = get_spark("adia11-silver-to-gold")
    silver = read_hudi(spark, SILVER_PATH).cache()
    print(f"[gold] offres Silver lues : {silver.count()}", flush=True)

    tables = build_gold(silver)
    # Chaque table Gold est écrite deux fois : en Hudi (upsert sur gold_key) et en Parquet simple,
    # que le tableau de bord lit sans avoir besoin de Spark.
    for name, partition in PARTITIONS.items():
        df = tables[name].cache()
        write_hudi(df, GOLD_PATHS[name], table=f"gold_{name}", key="gold_key",
                   precombine="computed_at", partition=partition)
        export_parquet(df.drop("computed_at"), name)
        print(f"[gold] {name} : {df.count()} lignes", flush=True)

    export_parquet(tables["kpis"], "kpis")
    print(f"[gold] terminé, copies Parquet dans {EXPORT_PATH}", flush=True)


if __name__ == "__main__":
    main()
