"""MLlib : regroupement des métiers (Tokenizer -> StopWords -> Word2Vec -> KMeans).

Chaque offre (titre + compétences extraites) devient un vecteur Word2Vec (moyenne des mots) ;
KMeans (distance cosinus) regroupe les offres proches. On teste plusieurs valeurs de k
et on garde celle qui maximise le coefficient de silhouette.
"""
from __future__ import annotations

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import Normalizer, RegexTokenizer, StopWordsRemover, Word2Vec
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def run_clustering(silver: DataFrame, k_candidates=(5, 6, 8, 10, 12), vector_size: int = 32, seed: int = 42) -> dict:
    spark = silver.sparkSession
    # Texte « informatif » : titre + compétences extraites (« machine learning » -> « machine_learning »).
    # Le reste de la description (formules d'introduction, avantages...) est du bruit qui regroupe les
    # offres par style de rédaction au lieu de les regrouper par métier.
    skill_tokens = F.concat_ws(" ", F.transform("skills", lambda s: F.regexp_replace(s, r"[ /]", "_")))
    data = silver.select(
        "job_id", "title", "job_category", "city", "posted_month", "skills",
        F.concat_ws(" ", F.col("title"), skill_tokens).alias("text"),
    ).cache()
    n = data.count()
    if n < 50:
        raise ValueError(f"Pas assez d'offres pour le clustering ({n} < 50)")

    stop_words = StopWordsRemover.loadDefaultStopWords("english") + StopWordsRemover.loadDefaultStopWords("french")
    prep = Pipeline(stages=[
        RegexTokenizer(inputCol="text", outputCol="tokens", pattern=r"[^\p{L}0-9+#_]+", minTokenLength=2),
        StopWordsRemover(inputCol="tokens", outputCol="filtered", stopWords=stop_words),
        Word2Vec(vectorSize=vector_size, minCount=2, maxIter=5, seed=seed, inputCol="filtered", outputCol="w2v"),
        Normalizer(inputCol="w2v", outputCol="features", p=2.0),
    ])
    prep_model = prep.fit(data)
    vectors = prep_model.transform(data).select(
        "job_id", "title", "job_category", "city", "posted_month", "skills", "features").cache()

    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster",
                                    metricName="silhouette", distanceMeasure="cosine")
    best = None
    scores = []
    for k in [k for k in k_candidates if k < n]:
        model = KMeans(k=k, seed=seed, maxIter=30, featuresCol="features", predictionCol="cluster",
                       distanceMeasure="cosine").fit(vectors)
        score = float(evaluator.evaluate(model.transform(vectors)))
        scores.append((k, score))
        if best is None or score > best[1]:
            best = (k, score, model)
    best_k, best_score, best_model = best

    assigned = best_model.transform(vectors).select(
        "job_id", "title", "job_category", "city", "posted_month", "skills", "cluster")

    # Résumé par cluster : taille, catégorie dominante, compétences les plus fréquentes
    sizes = assigned.groupBy("cluster").agg(F.count("*").alias("nb_offres"))
    cat_counts = assigned.groupBy("cluster", "job_category").count()
    rank = Window.partitionBy("cluster").orderBy(F.desc("count"), F.asc("job_category"))
    top_cat = (cat_counts.withColumn("rn", F.row_number().over(rank)).filter("rn = 1")
               .select("cluster", F.col("job_category").alias("categorie_dominante")))
    skill_counts = (assigned.select("cluster", F.explode("skills").alias("skill"))
                    .groupBy("cluster", "skill").agg(F.count("*").alias("nb")))
    top_skills = (skill_counts.groupBy("cluster")
                  .agg(F.sort_array(F.collect_list(F.struct("nb", "skill")), asc=False).alias("arr"))
                  .withColumn("top_competences", F.concat_ws(", ", F.slice(F.transform("arr", lambda x: x["skill"]), 1, 8)))
                  .select("cluster", "top_competences"))
    summary = (sizes.join(top_cat, "cluster").join(top_skills, "cluster", "left")
               .withColumn("label", F.concat(F.lit("Cluster "), F.col("cluster").cast("string"),
                                             F.lit(" · "), F.col("categorie_dominante"))))

    metrics = spark.createDataFrame(
        [(k, s, k == best_k) for k, s in scores], "k int, silhouette double, retenu boolean")
    return {"assigned": assigned, "summary": summary, "metrics": metrics,
            "prep_model": prep_model, "kmeans_model": best_model, "best_k": best_k, "silhouette": best_score}
