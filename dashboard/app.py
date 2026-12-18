"""Tableau de bord Streamlit — ADIA-11 : observatoire des compétences et des métiers.

Lit les copies Parquet de la zone Gold (gold_export/) dans MinIO, produites par les jobs Spark.
"""
from __future__ import annotations

import os
from decimal import Decimal

import pandas as pd
import plotly.express as px
import pyarrow.parquet as pq
import s3fs
import streamlit as st

ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
ACCESS = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
SECRET = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BUCKET = os.getenv("BUCKET", "datalake")

st.set_page_config(page_title="ADIA-11 · Compétences demandées", page_icon="📊", layout="wide")


@st.cache_resource
def get_fs() -> s3fs.S3FileSystem:
    return s3fs.S3FileSystem(key=ACCESS, secret=SECRET, client_kwargs={"endpoint_url": ENDPOINT},
                             use_listings_cache=False)


@st.cache_data(ttl=30, show_spinner=False)
def load(name: str) -> pd.DataFrame:
    try:
        df = pq.read_table(f"{BUCKET}/gold_export/{name}", filesystem=get_fs()).to_pandas()
    except Exception:  # noqa: BLE001 - table pas encore produite
        return pd.DataFrame()
    # Spark écrit certains calculs en DECIMAL : pandas les lit comme des objets Decimal.
    for col in df.columns:
        if df[col].dtype == object:
            first = df[col].dropna().head(1)
            if len(first) and isinstance(first.iloc[0], Decimal):
                df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


skills = load("skills_monthly")
categories = load("category_monthly")
ranking = load("skill_ranking")
cooc = load("skill_cooccurrence")
kpis = load("kpis")
cluster_summary = load("cluster_summary")
cluster_metrics = load("cluster_metrics")
quality = load("quality_report")

st.title("📊 Observatoire des compétences et des métiers")
st.caption("Projet Big Data ADIA-11 · Kafka → MinIO (Bronze) → Hudi (Silver/Gold) → Spark → Airflow → Streamlit")

if skills.empty or categories.empty:
    st.warning("La zone Gold est vide. Lancez le DAG **adia11_weekly_trends** dans Airflow "
               "(http://localhost:8080, admin / admin), puis rechargez cette page.")
    st.stop()

# ------------------------------------------------------------------ filtres
months = sorted(skills["posted_month"].unique())
with st.sidebar:
    st.header("Filtres")
    if len(months) >= 2:
        start, end = st.select_slider("Période (mois de publication)", options=months, value=(months[0], months[-1]))
    else:
        # Un seul mois : select_slider plante dans le navigateur (RangeError min == max)
        start = end = months[0]
        st.caption(f"Période : {months[0]} (un seul mois dans les données)")
    all_categories = sorted(skills["job_category"].unique())
    chosen_categories = st.multiselect("Métiers", all_categories, default=all_categories)
    all_cities = sorted(skills["city"].unique())
    chosen_cities = st.multiselect("Villes", all_cities, default=all_cities)
    if st.button("🔄 Rafraîchir les données"):
        st.cache_data.clear()
        st.rerun()


def apply(df: pd.DataFrame, has_skill_dims: bool = True) -> pd.DataFrame:
    mask = df["posted_month"].between(start, end)
    if "job_category" in df:
        mask &= df["job_category"].isin(chosen_categories)
    if "city" in df:
        mask &= df["city"].isin(chosen_cities)
    return df[mask]


f_skills = apply(skills)
f_cat = apply(categories)

# ------------------------------------------------------------------ indicateurs
k = kpis.iloc[0] if not kpis.empty else None
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Offres (filtre actuel)", f"{int(f_cat['nb_offres'].sum()):,}".replace(",", " "))
c2.metric("Offres au total", f"{int(k['total_offres']):,}".replace(",", " ") if k is not None else "–")
c3.metric("Compétences distinctes", int(k["nb_competences"]) if k is not None else "–")
c4.metric("Villes", int(k["nb_villes"]) if k is not None else "–")
c5.metric("Compétences / offre", float(k["competences_par_offre"]) if k is not None else "–")

tabs = st.tabs(["🏆 Compétences", "📈 Tendances", "💼 Métiers & villes", "🔗 Associations",
                "🧩 Clusters de métiers", "✅ Qualité des données"])

# ------------------------------------------------------------------ 1. compétences
with tabs[0]:
    # Le maximum du curseur = nombre de compétences distinctes présentes dans les données (70 ici)
    max_skills = max(int(skills["skill"].nunique()), 6)
    top_n = st.slider("Nombre de compétences affichées", 5, max_skills, min(15, max_skills))
    top = (f_skills.groupby("skill", as_index=False)["nb_offres"].sum()
           .nlargest(top_n, "nb_offres").sort_values("nb_offres"))
    fig = px.bar(top, x="nb_offres", y="skill", orientation="h", title="Compétences les plus demandées",
                 labels={"nb_offres": "Nombre d'offres", "skill": ""}, height=max(380, 24 * top_n))
    fig.update_yaxes(dtick=1)  # force l'affichage de TOUS les noms de compétences (Plotly en masque sinon)
    st.plotly_chart(fig, use_container_width=True)

    heat_skills = top.nlargest(15, "nb_offres")["skill"].tolist()
    heat = (f_skills[f_skills["skill"].isin(heat_skills)].groupby(["job_category", "skill"], as_index=False)
            ["nb_offres"].sum().pivot(index="job_category", columns="skill", values="nb_offres").fillna(0))
    if not heat.empty:
        st.plotly_chart(px.imshow(heat, aspect="auto", color_continuous_scale="Blues",
                                  title="Compétences clés par métier (nombre d'offres)"),
                        use_container_width=True)

# ------------------------------------------------------------------ 2. tendances
with tabs[1]:
    default_skills = top["skill"].tail(5).tolist() if len(top) else []
    picked = st.multiselect("Compétences à comparer", sorted(skills["skill"].unique()), default=default_skills)
    if picked:
        trend = (f_skills[f_skills["skill"].isin(picked)].groupby(["posted_month", "skill"], as_index=False)
                 ["nb_offres"].sum())
        if trend["posted_month"].nunique() >= 2:
            st.plotly_chart(px.line(trend, x="posted_month", y="nb_offres", color="skill", markers=True,
                                    title="Évolution du nombre d'offres par mois",
                                    labels={"posted_month": "Mois", "nb_offres": "Offres"}),
                            use_container_width=True)
        else:  # un seul mois : une courbe n'a pas de sens, on affiche des barres
            st.plotly_chart(px.bar(trend.sort_values("nb_offres"), x="nb_offres", y="skill", orientation="h",
                                   title="Offres par compétence (un seul mois dans les données)",
                                   labels={"nb_offres": "Offres", "skill": ""}), use_container_width=True)

    if not ranking.empty:
        month = st.selectbox("Mois analysé (variation de la part d'offres, en points)",
                             sorted(ranking["posted_month"].unique(), reverse=True))
        evo = ranking[(ranking["posted_month"] == month) & (ranking["nb_offres"] >= 5)].dropna(subset=["evolution_pts"])
        if evo.empty:
            st.info("Pas de variation à afficher : il faut au moins deux mois de données.")
        left, right = st.columns(2)
        up = evo.nlargest(8, "evolution_pts").sort_values("evolution_pts")
        down = evo.nsmallest(8, "evolution_pts").sort_values("evolution_pts", ascending=False)
        if not evo.empty:
            left.plotly_chart(px.bar(up, x="evolution_pts", y="skill", orientation="h", title="📈 En hausse",
                                 labels={"evolution_pts": "Points", "skill": ""}), use_container_width=True)
            right.plotly_chart(px.bar(down, x="evolution_pts", y="skill", orientation="h", title="📉 En baisse",
                                  labels={"evolution_pts": "Points", "skill": ""}), use_container_width=True)

# ------------------------------------------------------------------ 3. métiers & villes
with tabs[2]:
    left, right = st.columns(2)
    by_cat = f_cat.groupby("job_category", as_index=False)["nb_offres"].sum().sort_values("nb_offres")
    left.plotly_chart(px.bar(by_cat, x="nb_offres", y="job_category", orientation="h",
                             title="Offres par métier", labels={"nb_offres": "Offres", "job_category": ""}),
                      use_container_width=True)
    by_city = f_cat.groupby("city", as_index=False)["nb_offres"].sum().sort_values("nb_offres")
    right.plotly_chart(px.bar(by_city, x="nb_offres", y="city", orientation="h",
                              title="Offres par ville", labels={"nb_offres": "Offres", "city": ""}),
                       use_container_width=True)

    monthly = f_cat.groupby(["posted_month", "job_category"], as_index=False)["nb_offres"].sum()
    if monthly["posted_month"].nunique() >= 2:
        st.plotly_chart(px.area(monthly, x="posted_month", y="nb_offres", color="job_category",
                                title="Volume d'offres par mois et par métier",
                                labels={"posted_month": "Mois", "nb_offres": "Offres"}), use_container_width=True)
    else:  # un seul mois : une aire ne se dessine pas
        st.plotly_chart(px.bar(monthly, x="job_category", y="nb_offres", color="job_category",
                               title="Volume d'offres par métier (un seul mois dans les données)",
                               labels={"job_category": "", "nb_offres": "Offres"}), use_container_width=True)

    sal = f_cat.dropna(subset=["salaire_moyen"]).copy()
    if not sal.empty:
        sal["poids"] = sal["salaire_moyen"] * sal["nb_offres"]
        agg = sal.groupby("job_category", as_index=False).agg(poids=("poids", "sum"), n=("nb_offres", "sum"))
        agg["salaire_moyen"] = (agg["poids"] / agg["n"]).round(0)
        st.plotly_chart(px.bar(agg.sort_values("salaire_moyen"), x="salaire_moyen", y="job_category",
                               orientation="h", title="Salaire annuel moyen annoncé (offres renseignées)",
                               labels={"salaire_moyen": "Salaire moyen", "job_category": ""}),
                        use_container_width=True)

# ------------------------------------------------------------------ 4. associations
with tabs[3]:
    if cooc.empty:
        st.info("Pas encore de co-occurrences.")
    else:
        pairs = cooc.nlargest(20, "nb_offres").copy()
        pairs["paire"] = pairs["skill_a"] + " + " + pairs["skill_b"]
        st.plotly_chart(px.bar(pairs.sort_values("nb_offres"), x="nb_offres", y="paire", orientation="h",
                               title="Compétences les plus souvent demandées ensemble", height=560,
                               labels={"nb_offres": "Offres", "paire": ""}), use_container_width=True)
        chosen = st.selectbox("Associations d'une compétence", sorted(set(cooc["skill_a"]) | set(cooc["skill_b"])))
        rel = cooc[(cooc["skill_a"] == chosen) | (cooc["skill_b"] == chosen)].copy()
        rel["associée à"] = rel.apply(lambda r: r["skill_b"] if r["skill_a"] == chosen else r["skill_a"], axis=1)
        st.dataframe(rel.nlargest(15, "nb_offres")[["associée à", "nb_offres"]], hide_index=True,
                     use_container_width=True)

# ------------------------------------------------------------------ 5. clusters
with tabs[4]:
    if cluster_summary.empty:
        st.info("Les clusters seront disponibles après l'exécution de la tâche ml_job_clusters.")
    else:
        st.markdown("Regroupement **Word2Vec + KMeans** (MLlib) des offres selon leur texte : "
                    "les métiers proches se retrouvent dans le même cluster.")
        view = cluster_summary.sort_values("nb_offres", ascending=False)
        st.plotly_chart(px.bar(view, x="label", y="nb_offres", title="Taille des clusters",
                               labels={"label": "", "nb_offres": "Offres"}), use_container_width=True)
        st.dataframe(view[["label", "nb_offres", "top_competences"]].rename(columns={
            "label": "Cluster", "nb_offres": "Offres", "top_competences": "Compétences dominantes"}),
            hide_index=True, use_container_width=True)
        if not cluster_metrics.empty:
            st.plotly_chart(px.line(cluster_metrics.sort_values("k"), x="k", y="silhouette", markers=True,
                                    title="Coefficient de silhouette selon k (cosinus)"),
                            use_container_width=True)

# ------------------------------------------------------------------ 6. qualité
with tabs[5]:
    if quality.empty:
        st.info("Le rapport qualité sera disponible après la tâche quality_check.")
    else:
        st.dataframe(quality[["regle", "valeur", "seuil", "gravite", "statut"]].rename(columns={
            "regle": "Règle", "valeur": "Valeur mesurée", "seuil": "Seuil", "gravite": "Gravité",
            "statut": "Statut"}), hide_index=True, use_container_width=True)
        st.caption(f"Calculé le {quality['calcule_le'].max()}")

if k is not None:
    st.caption(f"Données Gold calculées le {k['calcule_le']} · offres publiées du {k['premiere_offre']} "
               f"au {k['derniere_offre']}")