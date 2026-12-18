"""Transformations Spark pures (sans MinIO ni Hudi) : testables en local.

Chaîne : Bronze (JSON brut) -> parse -> nettoyage -> dédoublonnage -> Silver
         Silver -> agrégats Spark SQL -> Gold
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from skills_dictionary import CATEGORY_RULES, DEFAULT_CATEGORY, SKILL_PATTERNS

# Schéma JSON des messages du topic « offres »
OFFER_SCHEMA = T.StructType([
    T.StructField("job_id", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("company", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("contract_type", T.StringType()),
    T.StructField("experience_level", T.StringType()),
    T.StructField("description", T.StringType()),
    T.StructField("posted_date", T.StringType()),
    T.StructField("salary_min", T.DoubleType()),
    T.StructField("salary_max", T.DoubleType()),
    T.StructField("source", T.StringType()),
    T.StructField("updated_at", T.StringType()),
    T.StructField("event_type", T.StringType()),
])

SILVER_COLUMNS = [
    "job_id", "title", "job_category", "company", "city", "country", "contract_type", "experience_level",
    "description", "skills", "n_skills", "salary_min", "salary_max", "salary_avg", "posted_date",
    "posted_month", "source", "event_type", "updated_at", "source_offset",
]


# ------------------------------------------------------------------ Bronze -> Silver
def parse_bronze(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Parse le JSON brut. Retourne (messages valides, messages rejetés)."""
    # Schéma explicite : pas d'inférence, et un message illisible donne un job_id nul au lieu d'arrêter le job.
    parsed = bronze.withColumn("j", F.from_json("raw_value", OFFER_SCHEMA))
    is_valid = F.col("j.job_id").isNotNull()
    valid = parsed.filter(is_valid).select("j.*", F.col("kafka_offset").alias("source_offset"), "kafka_timestamp")
    rejected = parsed.filter(~is_valid).select(
        F.lit("json_invalide").alias("motif"),
        F.col("raw_value").alias("contenu"),
        F.col("kafka_offset"),
    )
    return valid, rejected


def skills_column(text_col: str):
    """Tableau des compétences trouvées dans la colonne de texte (en minuscules)."""
    detections = [F.when(F.col(text_col).rlike(pattern), F.lit(skill)) for skill, pattern in SKILL_PATTERNS.items()]
    return F.filter(F.array(*detections), lambda item: item.isNotNull())


def category_column(title_lower_col: str):
    expr = None
    for pattern, label in CATEGORY_RULES:
        condition = F.col(title_lower_col).rlike(pattern)
        expr = F.when(condition, label) if expr is None else expr.when(condition, label)
    return expr.otherwise(DEFAULT_CATEGORY)


def _squash(col):
    return F.trim(F.regexp_replace(col, r"\s+", " "))


def clean_offers(df: DataFrame) -> DataFrame:
    """Normalise les champs, extrait les compétences et marque les lignes invalides."""
    title_c = F.initcap(F.lower(_squash(F.col("title"))))
    desc_c = _squash(F.regexp_replace(F.lower(F.col("description")), r"<[^>]+>", " "))
    contract_l = F.lower(_squash(F.col("contract_type")))
    out = (
        df.withColumn("job_id", F.trim("job_id"))
        .withColumn("title_c", title_c)
        .withColumn("title_lc", F.lower(F.col("title_c")))
        .withColumn("desc_c", desc_c)
        .withColumn("company_c", F.coalesce(F.initcap(_squash(F.col("company"))), F.lit("Inconnue")))
        .withColumn("city_c", F.when(F.col("city").isNull() | (F.trim(F.col("city")) == ""), F.lit("Non précisée"))
                    .otherwise(F.initcap(F.lower(_squash(F.col("city"))))))
        .withColumn("country_c", F.coalesce(F.initcap(F.lower(_squash(F.col("country")))), F.lit("Inconnu")))
        .withColumn("contract_c", F.when(contract_l.isin("cdi", "permanent", "full-time"), F.lit("CDI"))
                    .when(contract_l == "cdd", F.lit("CDD"))
                    .when(contract_l.isNull(), F.lit("Non précisé"))
                    .otherwise(F.initcap(contract_l)))
        .withColumn("experience_c", F.coalesce(F.initcap(F.lower(_squash(F.col("experience_level")))),
                                               F.lit("Non précisé")))
        .withColumn("posted_d", F.to_date(F.substring(F.trim(F.col("posted_date")), 1, 10)))
        .withColumn("updated_ts", F.to_timestamp("updated_at"))
        .withColumn("sal_min", F.when(F.col("salary_min") > 0, F.col("salary_min")))
        .withColumn("sal_max", F.when(F.col("salary_max") > 0, F.col("salary_max")))
        .withColumn("skill_text", F.concat_ws(" ", F.col("title_lc"), F.col("desc_c")))
    )
    out = (
        out.withColumn("skills", skills_column("skill_text"))
        .withColumn("job_category", category_column("title_lc"))
        .withColumn("is_valid", F.col("job_id").isNotNull() & (F.col("job_id") != "")
                    & F.col("title_c").isNotNull() & (F.col("title_c") != "")
                    & F.col("posted_d").isNotNull() & F.col("updated_ts").isNotNull()
                    & (F.length("desc_c") > 0))
    )
    return out


def to_silver(clean: DataFrame) -> DataFrame:
    """Sélectionne et renomme les colonnes du schéma Silver."""
    return clean.select(
        "job_id",
        F.col("title_c").alias("title"),
        "job_category",
        F.col("company_c").alias("company"),
        F.col("city_c").alias("city"),
        F.col("country_c").alias("country"),
        F.col("contract_c").alias("contract_type"),
        F.col("experience_c").alias("experience_level"),
        F.col("desc_c").alias("description"),
        "skills",
        F.size("skills").alias("n_skills"),
        F.col("sal_min").alias("salary_min"),
        F.col("sal_max").alias("salary_max"),
        F.when(F.col("sal_min").isNotNull() & F.col("sal_max").isNotNull(),
               F.round((F.col("sal_min") + F.col("sal_max")) / 2, 0)).alias("salary_avg"),
        F.col("posted_d").alias("posted_date"),
        F.date_format("posted_d", "yyyy-MM").alias("posted_month"),
        "source",
        "event_type",
        F.col("updated_ts").alias("updated_at"),
        "source_offset",
    )


def invalid_rows(clean: DataFrame) -> DataFrame:
    """Lignes parsables mais invalides (champs obligatoires manquants) -> quarantaine."""
    return clean.filter(~F.col("is_valid")).select(
        F.lit("champs_obligatoires_manquants").alias("motif"),
        F.to_json(F.struct("job_id", "title", "posted_date")).alias("contenu"),
        F.col("source_offset").alias("kafka_offset"),
    )


def dedupe_latest(df: DataFrame) -> DataFrame:
    """Une seule ligne par job_id : la version la plus récente (updated_at, puis offset Kafka)."""
    # row_number() et non rank() : en cas d'égalité, rank() donnerait deux fois le rang 1 et laisserait un doublon.
    # L'offset Kafka départage deux versions qui ont la même date de mise à jour.
    window = Window.partitionBy("job_id").orderBy(F.col("updated_at").desc(), F.col("source_offset").desc())
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")


# ------------------------------------------------------------------ Silver -> Gold
def build_gold(silver: DataFrame) -> dict[str, DataFrame]:
    """Agrégats Spark SQL de la zone Gold."""
    spark = silver.sparkSession
    silver.createOrReplaceTempView("silver_offres")
    # explode : une ligne par compétence, pour pouvoir ensuite compter avec GROUP BY.
    spark.sql(
        """
        SELECT job_id, job_category, city, posted_month, salary_avg, skill
        FROM silver_offres LATERAL VIEW explode(skills) t AS skill
        """
    ).createOrReplaceTempView("offres_skills")

    skills_monthly = spark.sql(
        """
        SELECT skill, job_category, city, posted_month,
               COUNT(DISTINCT job_id)      AS nb_offres,
               ROUND(AVG(salary_avg), 0)   AS salaire_moyen
        FROM offres_skills
        GROUP BY skill, job_category, city, posted_month
        """
    ).withColumn("gold_key", F.concat_ws("|", "skill", "job_category", "city", "posted_month"))

    category_monthly = spark.sql(
        """
        SELECT job_category, city, posted_month,
               COUNT(*)                    AS nb_offres,
               ROUND(AVG(salary_avg), 0)   AS salaire_moyen
        FROM silver_offres
        GROUP BY job_category, city, posted_month
        """
    ).withColumn("gold_key", F.concat_ws("|", "job_category", "city", "posted_month"))

    ranking = spark.sql(
        """
        WITH m AS (
            SELECT posted_month, skill, COUNT(DISTINCT job_id) AS nb_offres
            FROM offres_skills GROUP BY posted_month, skill
        ), t AS (
            SELECT posted_month, COUNT(*) AS total_offres FROM silver_offres GROUP BY posted_month
        )
        SELECT m.posted_month, m.skill, m.nb_offres, t.total_offres,
               ROUND(CAST(100.0 * m.nb_offres / t.total_offres AS DOUBLE), 2) AS part_pct,
               RANK() OVER (PARTITION BY m.posted_month ORDER BY m.nb_offres DESC) AS rang
        FROM m JOIN t ON m.posted_month = t.posted_month
        """
    )
    # lag() lit la part du mois précédent pour la même compétence ; elle est nulle pour le premier mois.
    by_skill = Window.partitionBy("skill").orderBy("posted_month")
    ranking = (
        ranking.withColumn("part_pct_precedent", F.lag("part_pct").over(by_skill))
        .withColumn("evolution_pts", F.round(F.col("part_pct") - F.col("part_pct_precedent"), 2))
        .withColumn("gold_key", F.concat_ws("|", "posted_month", "skill"))
    )

    cooccurrence = spark.sql(
        """
        SELECT a.skill AS skill_a, b.skill AS skill_b, COUNT(*) AS nb_offres
        FROM offres_skills a JOIN offres_skills b
          ON a.job_id = b.job_id AND a.skill < b.skill
        GROUP BY a.skill, b.skill
        HAVING COUNT(*) >= 3
        """
    ).withColumn("gold_key", F.concat_ws("|", "skill_a", "skill_b"))

    kpi = silver.agg(
        F.countDistinct("job_id").alias("total_offres"),
        F.countDistinct("city").alias("nb_villes"),
        F.countDistinct("company").alias("nb_entreprises"),
        F.round(F.avg("n_skills"), 2).alias("competences_par_offre"),
        F.min("posted_date").alias("premiere_offre"),
        F.max("posted_date").alias("derniere_offre"),
    ).first().asDict()
    kpi["nb_competences"] = spark.sql("SELECT COUNT(DISTINCT skill) FROM offres_skills").first()[0]
    kpis = spark.createDataFrame([kpi]).withColumn("calcule_le", F.current_timestamp())

    stamp = F.current_timestamp()
    return {
        "skills_monthly": skills_monthly.withColumn("computed_at", stamp),
        "category_monthly": category_monthly.withColumn("computed_at", stamp),
        "skill_ranking": ranking.withColumn("computed_at", stamp),
        "skill_cooccurrence": cooccurrence.withColumn("computed_at", stamp),
        "kpis": kpis,
    }
