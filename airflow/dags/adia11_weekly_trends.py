"""DAG hebdomadaire ADIA-11 : mise à jour des tendances de compétences.

Le flux Kafka -> Bronze tourne en continu (service spark-streaming). Ce DAG traite ensuite
les données accumulées :

  check_bronze_not_empty -> bronze_to_silver_hudi -> quality_check -> silver_to_gold_hudi
                         -> ml_job_clusters -> hudi_incremental_demo -> pipeline_done

Si le contrôle qualité échoue (règle critique), la suite (Gold, ML) n'est pas exécutée.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Début de la commande shell commune : submit.sh lance spark-submit avec les paquets Hudi, S3A (MinIO) et Kafka.
# Chaque tâche Spark ajoute à la suite le nom de son script (ex. .../02_bronze_to_silver_hudi.py).
SUBMIT = "bash /opt/adia11/spark/submit.sh /opt/adia11/spark/jobs"


def check_bronze_not_empty() -> None:
    """Échoue si la zone Bronze ne contient encore aucun fichier."""
    # Import fait ici et non en haut du fichier : le client MinIO n'est chargé que quand la tâche s'exécute,
    # ce qui garde l'analyse du DAG par Airflow rapide.
    from minio import Minio

    # L'adresse de MinIO vient des variables d'environnement du conteneur (docker-compose) ;
    # le client Minio attend « minio:9000 » sans « http:// ».
    endpoint = os.environ["MINIO_ENDPOINT"].replace("http://", "").replace("https://", "")
    # secure=False : connexion HTTP simple, car on est sur le réseau privé de Docker (pas de TLS).
    client = Minio(endpoint, access_key=os.environ["MINIO_ACCESS_KEY"],
                   secret_key=os.environ["MINIO_SECRET_KEY"], secure=False)
    # On liste récursivement bronze/offres/ et on ne garde que les fichiers .parquet
    # (on ignore les dossiers et les fichiers techniques de Spark).
    files = [o for o in client.list_objects(os.environ["BUCKET"], prefix="bronze/offres/", recursive=True)
             if o.object_name.endswith(".parquet")]
    # Aucun fichier : on lève une erreur, la tâche devient rouge et les tâches suivantes sont annulées (upstream_failed).
    if not files:
        raise RuntimeError("Zone Bronze vide : le streaming Kafka -> Bronze a-t-il démarré ?")
    # Message visible dans le journal de la tâche Airflow.
    print(f"{len(files)} fichiers Parquet dans la zone Bronze")


def pipeline_done() -> None:
    # Dernière tâche : simple message de fin, pour voir que toute la chaîne a réussi.
    print("Pipeline terminé : tables Hudi Silver/Gold à jour, tableau de bord prêt (http://localhost:8501).")


# owner : nom affiché dans Airflow. retries=1 : une 2e tentative automatique après 2 minutes
# si une tâche échoue (par exemple un Spark qui manque de mémoire ou un service pas encore prêt).
default_args = {"owner": "adia11", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    # Identifiant du DAG tel qu'il apparaît dans l'interface Airflow (http://localhost:8080).
    dag_id="adia11_weekly_trends",
    description="Silver -> contrôle qualité -> Gold -> MLlib (tendances des compétences)",
    # @weekly : une exécution par semaine (dimanche à minuit). On peut aussi la déclencher à la main (bouton ▶).
    schedule="@weekly",
    # Date à partir de laquelle Airflow peut planifier des exécutions.
    start_date=datetime(2026, 11, 1),
    # False : Airflow ne rejoue pas toutes les semaines manquées ; il lance seulement le dernier intervalle manqué.
    catchup=False,
    # Une seule exécution à la fois : Hudi n'accepte qu'un seul écrivain sur une table (sinon conflits).
    max_active_runs=1,
    default_args=default_args,
    tags=["adia11", "bigdata", "hudi", "spark"],
) as dag:
    # Une tâche = un nœud du graphe. PythonOperator exécute une fonction Python (ici : Bronze a-t-il des fichiers ?).
    check_bronze = PythonOperator(task_id="check_bronze_not_empty", python_callable=check_bronze_not_empty)

    # BashOperator : exécute une commande shell, ici un spark-submit. Chaque job Spark a sa propre tâche.
    silver = BashOperator(task_id="bronze_to_silver_hudi", bash_command=f"{SUBMIT}/02_bronze_to_silver_hudi.py ")
    # Porte qualité : le script sort avec le code 1 si une règle critique échoue, ce qui bloque Gold et ML.
    quality = BashOperator(task_id="quality_check", bash_command=f"{SUBMIT}/05_quality_check.py ")
    gold = BashOperator(task_id="silver_to_gold_hudi", bash_command=f"{SUBMIT}/03_silver_to_gold_hudi.py ")
    clusters = BashOperator(task_id="ml_job_clusters", bash_command=f"{SUBMIT}/04_ml_job_clusters.py ")
    # Démonstration Hudi (requête incrémentale / time travel). retries=0 : on ne la rejoue pas automatiquement.
    incremental = BashOperator(task_id="hudi_incremental_demo", bash_command=f"{SUBMIT}/06_hudi_incremental_demo.py ",
                               # (retries=0 remplace la valeur par défaut retries=1 définie plus haut pour cette seule tâche.)
                               retries=0)
    done = PythonOperator(task_id="pipeline_done", python_callable=pipeline_done)

    # L'opérateur >> signifie « puis » : chaque tâche ne démarre que si la précédente a réussi.
    # C'est l'ordre du pipeline : Bronze -> Silver -> qualité -> Gold -> clusters ML -> démo Hudi -> fin.
    check_bronze >> silver >> quality >> gold >> clusters >> incremental >> done
