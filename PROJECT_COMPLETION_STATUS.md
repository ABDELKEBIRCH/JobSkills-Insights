# PROJECT_COMPLETION_STATUS — ADIA-11 (version finale)

Dernière mise à jour : voir la section « Journal » en bas. Ce fichier est la référence de reprise.

## Règles du guide du prof à respecter (ne jamais les oublier)

Source : `Projets_BigData_ADIA_IL_ISSE.xlsx` (feuille « Guide général » + feuille ADIA).

- Architecture imposée : Sources → Kafka → Bronze → Hudi Silver/Gold → Spark → Dashboard, orchestrée par Airflow, déployée par Docker Compose. **Rien ne doit être remplacé.**
- Stack autorisée : Kafka, MinIO/HDFS, Hudi (COW/MOR), Spark (DataFrames, SQL, Structured Streaming, MLlib), Airflow, Superset/Grafana/Streamlit, Docker + Compose, Git (GitHub/GitLab).
- **Un seul `docker-compose.yml`** ; la plateforme démarre avec `docker compose up` ; README clair.
- Livrables : cahier des charges (**PDF**), code (lien Git), rapport final (**PDF**), support de présentation (PDF/PPTX).
- Évaluation : 60 % groupe (architecture, Kafka, Hudi, Spark, Airflow, dashboard, Docker/README, rapport/soutenance) + 40 % individuel (maîtrise de sa partie, contribution Git visible, compréhension globale, oral). Absence non justifiée = 0.
- Soutenance : démo `docker compose up`, flux Kafka, tables Hudi, DAG Airflow, dashboard. Le jury peut demander de modifier du code.
- Sujet ADIA-11 : Tokenizer + Word2Vec + KMeans (MLlib), Spark SQL pour le classement, DAG hebdomadaire, Gold = compétences par métier/ville/mois.
- Conséquence : tout ajout (MLflow, CI/CD, notebook, gouvernance) est **optionnel et non bloquant** : la plateforme de base doit démarrer et fonctionner exactement comme avant.

## État des tâches

| # | Tâche | État |
|---|---|---|
| 0 | Audit du projet, baseline : 7 tests existants passent (7 passed, 42 s) | ✅ fait |
| 1 | MLflow : `spark/jobs/tracking.py` + hook dans `04_ml_job_clusters.py` | ✅ fait, 3 tests passent |
| 2 | MLflow : service Compose + `mlflow/Dockerfile` + variables d'environnement | ✅ fait ; testé de bout en bout avec un vrai serveur MLflow + S3 émulé (le build Docker et le vrai MinIO n'ont PAS pu être exécutés ici) |
| 3 | GitHub Actions + `requirements-dev.txt` + `.env.example` | ✅ fait ; workflow validé par actionlint (non exécuté sur GitHub) |
| 4 | Notebook Jupyter exécuté | ✅ fait : 22 cellules, exécuté sans erreur (45 s), 3 graphiques, 5 tests structurels |
| 5 | Gouvernance (catalogue, lignage, règle de schéma) | ✅ fait : `data_catalog.py`, `docs/gouvernance_donnees.md` (générée), règle dans 05, 8 tests passent |
| 6 | Documentation : README, concepts du cours, diagramme, rapport/cahier/guide (.md + .docx + PDF), présentation | ✅ fait |
| 7 | Validation finale + ZIP | ✅ fait : 23/23 tests, notebook ré-exécuté, compose valide ; voir `docs/validation_finale.md` |

## Fichiers modifiés / ajoutés

- Ajoutés (en plus : `docs/concepts_cours.md`, `docs/architecture_initiale.png`, `docs/*.pdf`, `docs/resultats_tests_finaux.txt`, `docs/validation_finale.md`) : `spark/jobs/tracking.py`, `spark/jobs/data_catalog.py`, `mlflow/Dockerfile`, `.github/workflows/ci.yml`, `requirements-dev.txt`, `.env.example`, `notebooks/adia11_pipeline_demo.ipynb`, `docs/gouvernance_donnees.md`, `tests/test_tracking_mlflow.py`, `tests/test_governance.py`, `tests/test_notebook.py`, `PROJECT_COMPLETION_STATUS.md`
- Modifiés : `spark/jobs/04_ml_job_clusters.py` (import + 1 appel optionnel), `spark/jobs/05_quality_check.py` (1 règle d'alerte « schéma conforme au catalogue »), `airflow/Dockerfile` (client `mlflow-skinny`), `docs/presentation_soutenance.pptx`, README et docs, `docker-compose.yml` (service `mlflow`, volume `mlflow-data`, variable `MLFLOW_TRACKING_URI` du service airflow), `.gitignore` (.env, mlruns/, .ipynb_checkpoints/)

## Journal

- Session 1 : audit, baseline 7/7, écriture de tracking.py et de ses tests.
- Session 2 (reprise) : l'archive rattachée est identique à l'originale ; reprise depuis la copie de travail.
- Session 2 : MLflow (server testé avec SQLAlchemy épinglé : MLflow 2.16.2 plante avec SQLAlchemy >= 2.1), CI, gouvernance, notebook terminés. Reste : README, concepts du cours, diagramme, rapport/PDF, validation finale, ZIP.

## Constats à corriger dans la documentation d'origine
- Les docs annonçaient 9 services Compose ; le fichier d'origine en contient **8** (minio-init n'existe plus). Avec `mlflow` : **9** services.
- Le guide du prof demande le cahier des charges et le rapport en **PDF** ; l'archive ne contient que .md/.docx → générer les PDF.
- Le rapport contient des placeholders : « Étudiant N » (section 8) et captures d'écran (section 5.4) : à remplir par l'équipe.
- Aucun dépôt Git dans l'archive (pas de dossier .git) : voir README, section Git.
- Session 2 (fin) : documentation, diagramme, PPTX, PDF, validation finale. Correction trouvée à la fin : le client MLflow n'était pas dans l'image Airflow (ajouté). Reste pour l'équipe : lancer `docker compose up -d --build` + le DAG localement, compléter les noms et captures du rapport, initialiser/pousser Git.

## Reprise éventuelle
Lire `docs/validation_finale.md` §4 (« À lancer sur votre machine ») et §6 (limites). Rien d'autre n'est en attente côté code.
