# Vérification réelle d'Airflow et de la porte qualité (Wissal, membre 2)

Premier lancement complet de la plateforme (`docker compose up -d --build`) sur un portable Windows, puis exécution du DAG `adia11_weekly_trends`.

## Ce qui a été observé

| Étape | Résultat |
|---|---|
| 9 services Compose (dont `mlflow`) | tous « Up » ; `kafka` et `mlflow` « healthy » |
| `check_bronze_not_empty` | succès |
| `bronze_to_silver_hudi` | succès |
| `quality_check` | **échec** : règle critique « Doublons de job_id » = 1527 sur 101649 lignes |
| `silver_to_gold_hudi`, `ml_job_clusters`, `hudi_incremental_demo`, `pipeline_done` | `upstream_failed` (la porte qualité a bloqué la suite, comme prévu) |

Autres règles du rapport qualité (toutes OK) : Silver non vide, titres nuls = 0, dates nulles = 0, offres sans compétence 0 %, villes non précisées 3,03 %, rejets 1,96 %, colonnes conformes au catalogue.

## Cause

La table Silver est partitionnée par `posted_month`. L'index Hudi par défaut (BLOOM) ne cherche une clé que dans la partition de la ligne entrante. Après un redémarrage, le producteur repart de `OFF-000001` (même graine) avec une date « maintenant » différente : un même `job_id` peut changer de mois et être écrit une 2e fois dans une autre partition.

## Correctif

`write_hudi(..., global_index=True)` pour la table Silver uniquement : `hoodie.index.type=GLOBAL_BLOOM` et `hoodie.bloom.index.update.partition.path=true`. La ligne est déplacée vers sa nouvelle partition au lieu d'être dupliquée. La table Silver contaminée a été supprimée puis reconstruite depuis Bronze (Bronze = source de vérité).


## Autres constats

- Après un crash de Docker Desktop, le webserver Airflow a refusé de démarrer (`Already running on PID 23 (or pid file ... is stale)`) : fichier `airflow-webserver.pid` obsolète. Solution : `docker compose rm -f airflow` puis `docker compose up -d airflow`.
- Le cache Ivy (`ivy-cache`) corrompu par un redémarrage pendant le téléchargement des JAR provoquait `Failed to find data source: kafka`. Solution : supprimer le volume `ivy-cache` et relancer.
- Le DAG est hebdomadaire avec `catchup=False` : Airflow lance malgré tout le dernier intervalle manqué (ici 2026-11-22) dès son démarrage, sans attendre un déclenchement manuel.
