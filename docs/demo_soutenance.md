# Déroulé de la démonstration (≈ 10 minutes)

Avant la soutenance : `docker compose up -d --build` au moins **15 minutes avant** (téléchargement des jars),
puis `.\scripts\check_services.ps1`. Garder les onglets du navigateur ouverts.

| # | Étape | Où | À montrer | Phrase clé |
|---|---|---|---|---|
| 1 | Lancement | terminal : `docker compose ps` | les 9 services (`kafka-init` terminé, `kafka` et `mlflow` « healthy ») | « Une seule commande démarre toute la plateforme. » |
| 2 | Flux Kafka | http://localhost:8082 → topic `offres` | des messages qui arrivent, 3 partitions, clé = `job_id` | « La clé garde l'ordre des versions d'une même offre. » |
| 3 | Zone Bronze | http://localhost:9001 (minioadmin / minioadmin) → `datalake/bronze/offres/` | fichiers Parquet contenant le JSON brut | « Bronze garde tout, on peut tout rejouer. » |
| 4 | Streaming | http://localhost:4040 | le job Structured Streaming actif | « Micro-batchs de 30 s de Kafka vers Bronze. » |
| 5 | DAG Airflow | http://localhost:8080 (admin / admin) → `adia11_weekly_trends` → **Trigger DAG** | les 7 tâches qui passent au vert | « Si `quality_check` échoue, Gold et ML ne s'exécutent pas. » |
| 6 | Tables Hudi | MinIO → `silver/offres/` et `gold/` | dossier `.hoodie`, partitions `posted_month=…` | « Hudi apporte l'upsert, l'historique et le time travel. » |
| 7 | Upsert / incrémental | journal de la tâche `hudi_incremental_demo` | commits, requête incrémentale, time travel | « Une version ancienne arrivée en retard n'écrase pas la récente. » |
| 8 | MLflow | http://localhost:5000 → `adia11-job-clusters` | run parent, sous-runs par k, silhouette, artefacts | « Le k retenu est celui de silhouette maximale. » |
| 9 | Suivi non bloquant | `docker compose stop mlflow`, relancer `ml_job_clusters` | la tâche réussit malgré `suivi ignoré` ; puis `docker compose start mlflow` | « Le suivi ne peut jamais faire échouer le pipeline. » |
| 10 | Dashboard | http://localhost:8501 (rafraîchir) | compétences, tendances, clusters, onglet qualité | « Le dashboard lit des copies Parquet du Gold, sans Spark. » |

## Questions probables du jury

- *Pourquoi Bronze / Silver / Gold ?* Bronze = brut rejouable, Silver = nettoyé et dédoublonné, Gold = indicateurs prêts à lire.
- *Pourquoi Hudi ?* Upsert sur `job_id`, précombinaison sur `updated_at`, requêtes incrémentales, time travel.
- *Pourquoi un index global sur Silver ?* Sans lui, un même `job_id` qui change de mois est écrit deux fois (1 527 doublons constatés lors d'un vrai lancement) ; `GLOBAL_BLOOM` déplace la ligne au lieu de la dupliquer.
- *Comment est choisi k ?* On teste k = 5, 6, 8, 10, 12 et on garde la silhouette (distance cosinus) la plus élevée.
- *Que se passe-t-il si MLflow est arrêté ?* Le job passe, le suivi est ignoré (étape 9).
- *Que faire si un service tombe ?* `docker compose logs <service>`, puis `docs/depannage.md`.

## Plan B en cas de problème

- Un service ne démarre pas : `.\scripts\reset.ps1`, puis attendre 5 min.
- Machine trop lente : `docker-compose.override.example.yml` (limites mémoire, voir `docs/docker.md`).
- Dashboard vide : le DAG n'a pas tourné (étape 5), ce n'est pas une panne.
- Garder des **captures d'écran** de chaque étape dans le rapport (section 5.4) pour pouvoir les montrer si la démo en direct échoue.
