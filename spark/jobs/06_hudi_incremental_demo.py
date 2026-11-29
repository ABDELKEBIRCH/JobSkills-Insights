"""Démonstration Hudi : historique des commits, requête incrémentale et time travel sur la table Silver.

Usage : 06_hudi_incremental_demo.py [--begin <instant>]
Sans --begin, on lit les changements du dernier commit.
"""
import argparse

from pyspark.sql import functions as F

from common import SILVER_PATH, get_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--begin", help="instant Hudi (ex. 20261112210000000) : changements strictement après")
    args = parser.parse_args()

    spark = get_spark("adia11-hudi-demo")
    snapshot = spark.read.format("hudi").load(SILVER_PATH)
    commits = [r[0] for r in snapshot.select("_hoodie_commit_time").distinct()
               .orderBy("_hoodie_commit_time").collect()]
    print(f"[hudi] commits présents dans la timeline : {commits}", flush=True)
    if len(commits) < 2 and not args.begin:
        print("[hudi] un seul commit : relancez le DAG après de nouveaux messages pour voir l'incrémental.")
        return

    begin = args.begin or commits[-2]
    incremental = (spark.read.format("hudi")
                   .option("hoodie.datasource.query.type", "incremental")
                   .option("hoodie.datasource.read.begin.instanttime", begin)
                   .load(SILVER_PATH))
    print(f"[hudi] requête incrémentale (après {begin}) : {incremental.count()} offres modifiées ou ajoutées")
    incremental.select("job_id", "title", "updated_at", "_hoodie_commit_time").orderBy(F.desc("updated_at")).show(10, False)

    as_of = commits[0]
    old = spark.read.format("hudi").option("as.of.instant", as_of).load(SILVER_PATH)
    print(f"[hudi] time travel (état au commit {as_of}) : {old.count()} offres, contre {snapshot.count()} aujourd'hui")


if __name__ == "__main__":
    main()
