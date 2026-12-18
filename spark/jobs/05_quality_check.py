"""Contrôle qualité de la zone Silver. Échoue (code de sortie 1) si une règle critique est violée,
ce qui bloque la suite du DAG Airflow."""
import sys

from pyspark.sql import functions as F

from common import REJECTS_PATH, SILVER_PATH, export_parquet, get_spark, read_hudi
from data_catalog import check_columns


def main() -> None:
    # Session Spark avec Hudi activé et connexion à MinIO (voir common.get_spark).
    spark = get_spark("adia11-quality-check")
    # Lecture de la dernière version de la table Silver. .cache() la garde en mémoire,
    # car on l'interroge plusieurs fois (comptages, mesures).
    silver = read_hudi(spark, SILVER_PATH).cache()

    # Nombre total de lignes de Silver.
    total = silver.count()
    # Nombre d'identifiants job_id différents. S'il est plus petit que le total, il y a des doublons
    # (une offre présente plusieurs fois alors que l'upsert Hudi devrait n'en garder qu'une).
    distinct_ids = silver.select("job_id").distinct().count()
    # Une seule passe sur les données pour 4 mesures : chaque test (vrai/faux) est converti en 1/0 puis additionné,
    # ce qui revient à compter combien de lignes ont le problème.
    metrics = silver.agg(
        F.sum(F.col("title").isNull().cast("int")).alias("titres_nuls"),
        F.sum((F.col("city") == "Non précisée").cast("int")).alias("villes_inconnues"),
        F.sum((F.col("n_skills") == 0).cast("int")).alias("offres_sans_competence"),
        F.sum(F.col("posted_date").isNull().cast("int")).alias("dates_nulles"),
    ).first()
    # Les messages rejetés (quarantaine) sont dans un autre dossier de MinIO que Silver.
    try:
        rejets = spark.read.parquet(REJECTS_PATH).count()
    except Exception:  # noqa: BLE001 - dossier absent si aucun rejet
        rejets = 0

    # Gouvernance : le schéma réel de Silver doit correspondre au catalogue de données (data_catalog.py)
    missing_cols, unexpected_cols = check_columns(silver.columns, "silver_offres")
    n_schema_gaps = len(missing_cols) + len(unexpected_cols)
    if n_schema_gaps:
        print(f"[qualité] écart de schéma Silver : manquantes={missing_cols} inattendues={unexpected_cols}", flush=True)

    # Pourcentages arrondis à 2 décimales. Si Silver est vide, on met 100 % (le pire cas) au lieu de diviser par zéro.
    pct_sans_comp = round(100.0 * (metrics["offres_sans_competence"] or 0) / total, 2) if total else 100.0
    pct_villes = round(100.0 * (metrics["villes_inconnues"] or 0) / total, 2) if total else 100.0
    # Part des messages reçus qui ont été rejetés : rejets / (rejets + offres valides).
    pct_rejets = round(100.0 * rejets / (rejets + total), 2) if (rejets + total) else 0.0

    # Seuils : 0 = tolérance zéro pour les règles critiques ; 35 %, 10 % et 5 % = seuils d'alerte
    # choisis pour les données simulées (modifiables). Critique = bloque le DAG ; alerte = affichée seulement.
    # (règle, valeur mesurée, seuil, critique, ok)
    rules = [
        ("Silver non vide", float(total), 1.0, True, total >= 1),
        ("Doublons de job_id", float(total - distinct_ids), 0.0, True, total == distinct_ids),
        ("Titres nuls", float(metrics["titres_nuls"] or 0), 0.0, True, (metrics["titres_nuls"] or 0) == 0),
        ("Dates de publication nulles", float(metrics["dates_nulles"] or 0), 0.0, True,
         (metrics["dates_nulles"] or 0) == 0),
        ("% offres sans compétence détectée", pct_sans_comp, 35.0, False, pct_sans_comp <= 35.0),
        ("% villes non précisées", pct_villes, 10.0, False, pct_villes <= 10.0),
        ("% messages rejetés (quarantaine)", pct_rejets, 5.0, False, pct_rejets <= 5.0),
        ("Colonnes Silver non conformes au catalogue", float(n_schema_gaps), 0.0, False, n_schema_gaps == 0),
    ]
    # Le résultat devient un petit tableau Spark : une ligne par règle (nom, valeur, seuil, gravité, statut).
    report = spark.createDataFrame(
        [(name, value, threshold, "critique" if critical else "alerte", "OK" if ok else "KO")
         for name, value, threshold, critical, ok in rules],
        "regle string, valeur double, seuil double, gravite string, statut string",
    ).withColumn("calcule_le", F.current_timestamp())
    # Affiche le tableau dans le journal Airflow : c'est ce qu'on lit quand quality_check échoue.
    report.show(truncate=False)
    # Copie Parquet du rapport, lue par l'onglet « Qualité des données » du tableau de bord.
    export_parquet(report, "quality_report")

    # Liste des règles critiques non respectées (les alertes ne bloquent rien).
    failures = [name for name, _v, _t, critical, ok in rules if critical and not ok]
    if failures:
        print(f"[qualité] ECHEC des règles critiques : {failures}", flush=True)
        # Code de sortie 1 = échec : Airflow met quality_check en rouge et n'exécute ni Gold ni ML.
        sys.exit(1)
    print("[qualité] toutes les règles critiques sont respectées", flush=True)


if __name__ == "__main__":
    main()
