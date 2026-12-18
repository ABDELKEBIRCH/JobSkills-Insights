# Dépannage

Les cas 4 à 7 viennent du journal de vérification du premier lancement réel (`docs/verification_airflow_qualite.md`).
Le cas 1 a été rencontré en préparant ce projet sous Windows.

## Tableau rapide

| # | Symptôme | Cause | Solution |
|---|---|---|---|
| 1 | `docker compose up` : `read-only file system` sur `meta.db`, image « Interrupted » | le disque virtuel de Docker Desktop (WSL2) est passé en lecture seule (crash, disque plein) | quitter Docker Desktop, `wsl --shutdown`, relancer ; sinon *Troubleshoot > Clean / Purge data* ; vérifier l'espace libre |
| 2 | Docker remplit `C:` | le disque `docker_data.vhdx` est sur `C:` par défaut | *Settings > Resources > Advanced > Disk image location* |
| 3 | `port is already allocated` | un autre programme utilise 5000, 8080, 8501, 9000... | fermer ce programme, ou changer le port (`MLFLOW_PORT` pour MLflow, `ports:` pour les autres) |
| 4 | `Failed to find data source: kafka` | cache Ivy (`ivy-cache`) corrompu par un redémarrage pendant le téléchargement | `.\scripts\reset.ps1` (recrée le volume), ou `docker volume rm adia11-bigdata_ivy-cache` |
| 5 | Airflow ne démarre pas : `Already running on PID …` | fichier `airflow-webserver.pid` obsolète après un crash de Docker | `docker compose rm -f airflow` puis `docker compose up -d airflow` |
| 6 | Le DAG se lance seul au démarrage | `catchup=False` n'empêche pas d'exécuter le dernier intervalle manqué | normal : attendre sa fin ou le laisser tourner |
| 7 | `quality_check` échoue : « Doublons de job_id » | index Hudi par défaut : un `job_id` qui change de mois est écrit dans une 2ᵉ partition | corrigé par `global_index=True` (GLOBAL_BLOOM) pour Silver ; si Silver est contaminé : supprimer `silver/` dans MinIO et relancer le DAG (Bronze est la source de vérité) |
| 8 | `check_bronze_not_empty` échoue | le streaming n'a pas encore écrit | attendre 1 à 2 min ; `docker compose logs -f spark-streaming` |
| 9 | Le dashboard affiche « zone Gold vide » | le DAG n'a pas encore tourné | déclencher `adia11_weekly_trends` dans Airflow |
| 10 | Tâche Spark très lente la première fois | téléchargement des jars via Ivy | patienter (~5 min), ils sont ensuite en cache |
| 11 | Manque de mémoire, conteneurs tués | moins de ~6 Go de RAM libres | `docker-compose.override.example.yml`, ou réduire `--backfill` du producteur |
| 12 | `mlflow` ne démarre pas | MLflow 2.16.2 incompatible avec SQLAlchemy ≥ 2.1 | version épinglée dans `mlflow/Dockerfile` ; lire `docker compose logs mlflow` |
| 13 | Aucun run dans MLflow | `ml_job_clusters` pas encore exécutée, ou journal avec `suivi ignoré` | relancer la tâche et lire sa ligne `[mlflow] …` |
| 14 | L'image MinIO ne se télécharge pas | image Chainguard retirée ou indisponible | remplacer la ligne `image:` du service `minio` par une image compatible S3 |

## Commandes de diagnostic

```powershell
docker compose ps                                  # état de chaque service
docker compose logs --tail 50 <service>            # dernières lignes d'un service
docker compose config --quiet                      # le fichier Compose est-il valide ?
docker system df                                   # espace utilisé par Docker
.\scripts\check_services.ps1                       # tous les services répondent-ils ?
.\scripts\reset.ps1                                # redémarrage propre, données conservées
.\scripts\reset.ps1 -Full                          # tout effacer et reconstruire
```
