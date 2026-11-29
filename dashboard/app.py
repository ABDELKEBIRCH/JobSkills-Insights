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

# Connexion à MinIO : valeurs lues dans les variables d'environnement (par défaut celles du docker-compose).
ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
ACCESS = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
SECRET = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BUCKET = os.getenv("BUCKET", "datalake")

# Réglages de la page : titre de l'onglet du navigateur, icône, mise en page pleine largeur.
# Doit être le premier appel Streamlit du script.
st.set_page_config(page_title="ADIA-11 · Compétences demandées", page_icon="📊", layout="wide")


# cache_resource : la connexion S3 est créée une seule fois puis réutilisée (c'est une connexion, pas des données).
@st.cache_resource
def get_fs() -> s3fs.S3FileSystem:
    # s3fs permet à pandas/pyarrow de lire MinIO comme un disque. use_listings_cache=False : on voit toujours les fichiers les plus récents.
    return s3fs.S3FileSystem(key=ACCESS, secret=SECRET, client_kwargs={"endpoint_url": ENDPOINT},
                             use_listings_cache=False)


# cache_data : le tableau lu est gardé 30 secondes (ttl) pour ne pas relire MinIO à chaque clic de l'utilisateur.
@st.cache_data(ttl=30, show_spinner=False)
def load(name: str) -> pd.DataFrame:
    # Lit le dossier Parquet gold_export/<nom> et le convertit en tableau pandas.
    # S'il n'existe pas encore (DAG pas lancé), on renvoie un tableau vide au lieu de planter.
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


# Chargement des tables produites par Spark (dictionnaire de données : docs/gouvernance_donnees.md).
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

# Zone Gold vide : on affiche un message d'aide, et st.stop() arrête le script ici (rien d'autre n'est dessiné).
if skills.empty or categories.empty:
    st.warning("La zone Gold est vide. Lancez le DAG **adia11_weekly_trends** dans Airflow "
               "(http://localhost:8080, admin / admin), puis rechargez cette page.")
    st.stop()

# ------------------------------------------------------------------ filtres
# Liste triée des mois disponibles (format AAAA-MM) pour le curseur de période.
months = sorted(skills["posted_month"].unique())
with st.sidebar:
    st.header("Filtres")
    # Curseur à deux poignées : mois de début et mois de fin ; par défaut toute la période.
    start, end = st.select_slider("Période (mois de publication)", options=months, value=(months[0], months[-1]))
    all_categories = sorted(skills["job_category"].unique())
    # default = toutes les options cochées : au départ, aucun filtre n'est appliqué.
    chosen_categories = st.multiselect("Métiers", all_categories, default=all_categories)
    all_cities = sorted(skills["city"].unique())
    chosen_cities = st.multiselect("Villes", all_cities, default=all_cities)
    # Vide le cache puis relance le script pour recharger les données Gold les plus récentes.
    if st.button("🔄 Rafraîchir les données"):
        st.cache_data.clear()
        st.rerun()


# Applique les filtres de la barre latérale à un tableau : mask = vrai/faux pour chaque ligne,
# &= combine les conditions avec un ET. (Le paramètre has_skill_dims n'est pas utilisé.)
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
# k = l'unique ligne du tableau d'indicateurs globaux (kpis), ou None si ce tableau est vide.
k = kpis.iloc[0] if not kpis.empty else None
# 5 cases d'indicateurs. f"{n:,}".replace(",", " ") met un espace comme séparateur de milliers (12345 -> 12 345).
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Offres (filtre actuel)", f"{int(f_cat['nb_offres'].sum()):,}".replace(",", " "))
c2.metric("Offres au total", f"{int(k['total_offres']):,}".replace(",", " ") if k is not None else "–")
c3.metric("Compétences distinctes", int(k["nb_competences"]) if k is not None else "–")
c4.metric("Villes", int(k["nb_villes"]) if k is not None else "–")
c5.metric("Compétences / offre", float(k["competences_par_offre"]) if k is not None else "–")

# 6 onglets ; chaque bloc « with tabs[i] » ci-dessous dessine le contenu d'un onglet.
tabs = st.tabs(["🏆 Compétences", "📈 Tendances", "💼 Métiers & villes", "🔗 Associations",
                "🧩 Clusters de métiers", "✅ Qualité des données"])

# ------------------------------------------------------------------ 1. compétences
with tabs[0]:
    top_n = st.slider("Nombre de compétences affichées", 5, 30, 15)
    # Somme des offres par compétence sur la sélection, on garde les top_n plus fortes,
    # puis on trie pour que la plus demandée apparaisse en haut du graphique horizontal.
    top = (f_skills.groupby("skill", as_index=False)["nb_offres"].sum()
           .nlargest(top_n, "nb_offres").sort_values("nb_offres"))
    fig = px.bar(top, x="nb_offres", y="skill", orientation="h", title="Compétences les plus demandées",
                 labels={"nb_offres": "Nombre d'offres", "skill": ""}, height=max(380, 24 * top_n))
    st.plotly_chart(fig, use_container_width=True)

    # Carte de chaleur : les 15 compétences les plus demandées croisées avec les métiers.
    # fillna(0) : 0 offre quand la combinaison métier/compétence n'existe pas.
    heat_skills = top.nlargest(15, "nb_offres")["skill"].tolist()
    heat = (f_skills[f_skills["skill"].isin(heat_skills)].groupby(["job_category", "skill"], as_index=False)
            ["nb_offres"].sum().pivot(index="job_category", columns="skill", values="nb_offres").fillna(0))
    if not heat.empty:
        st.plotly_chart(px.imshow(heat, aspect="auto", color_continuous_scale="Blues",
                                  title="Compétences clés par métier (nombre d'offres)"),
                        use_container_width=True)

# ------------------------------------------------------------------ 2. tendances
with tabs[1]:
    # Par défaut on compare les 5 compétences les plus demandées (la fin de la liste triée).
    default_skills = top["skill"].tail(5).tolist() if len(top) else []
    picked = st.multiselect("Compétences à comparer", sorted(skills["skill"].unique()), default=default_skills)
    if picked:
        # Nombre d'offres par mois pour chaque compétence choisie.
        trend = (f_skills[f_skills["skill"].isin(picked)].groupby(["posted_month", "skill"], as_index=False)
                 ["nb_offres"].sum())
        st.plotly_chart(px.line(trend, x="posted_month", y="nb_offres", color="skill", markers=True,
                                title="Évolution du nombre d'offres par mois",
                                labels={"posted_month": "Mois", "nb_offres": "Offres"}),
                        use_container_width=True)

    if not ranking.empty:
        # evolution_pts = part d'offres de la compétence ce mois-ci moins sa part le mois précédent
        # (en points de pourcentage), calculée par Spark avec la fonction de fenêtre LAG.
        month = st.selectbox("Mois analysé (variation de la part d'offres, en points)",
                             sorted(ranking["posted_month"].unique(), reverse=True))
        # On ignore les compétences trop rares (moins de 5 offres) : leur variation n'est que du bruit.
        evo = ranking[(ranking["posted_month"] == month) & (ranking["nb_offres"] >= 5)].dropna(subset=["evolution_pts"])
        left, right = st.columns(2)
        # Les 8 plus fortes hausses et les 8 plus fortes baisses du mois choisi.
        up = evo.nlargest(8, "evolution_pts").sort_values("evolution_pts")
        down = evo.nsmallest(8, "evolution_pts").sort_values("evolution_pts", ascending=False)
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
    st.plotly_chart(px.area(monthly, x="posted_month", y="nb_offres", color="job_category",
                            title="Volume d'offres par mois et par métier",
                            labels={"posted_month": "Mois", "nb_offres": "Offres"}), use_container_width=True)

    # Salaire moyen par métier pondéré par le nombre d'offres : poids = salaire_moyen x nb_offres,
    # puis somme(poids) / somme(offres). Une simple moyenne des moyennes serait faussée.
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
        # Les 20 paires de compétences les plus souvent demandées dans la même offre.
        pairs = cooc.nlargest(20, "nb_offres").copy()
        pairs["paire"] = pairs["skill_a"] + " + " + pairs["skill_b"]
        st.plotly_chart(px.bar(pairs.sort_values("nb_offres"), x="nb_offres", y="paire", orientation="h",
                               title="Compétences les plus souvent demandées ensemble", height=560,
                               labels={"nb_offres": "Offres", "paire": ""}), use_container_width=True)
        chosen = st.selectbox("Associations d'une compétence", sorted(set(cooc["skill_a"]) | set(cooc["skill_b"])))
        rel = cooc[(cooc["skill_a"] == chosen) | (cooc["skill_b"] == chosen)].copy()
        # Pour chaque paire contenant la compétence choisie, on garde l'« autre » compétence de la paire.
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
        # Clusters triés du plus gros au plus petit (nombre d'offres).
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

# Pied de page : date du calcul Gold et période couverte par les offres.
if k is not None:
    st.caption(f"Données Gold calculées le {k['calcule_le']} · offres publiées du {k['premiere_offre']} "
               f"au {k['derniere_offre']}")
