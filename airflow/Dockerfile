# Point de départ : l'image officielle d'Airflow 2.9.3 avec Python 3.11.
FROM apache/airflow:2.9.3-python3.11

# Il faut être root pour installer des paquets système avec apt.
USER root
# Java est indispensable car Spark tourne sur la JVM ; procps fournit des outils système (ps) utilisés par Spark.
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
# Indique à Spark où se trouve Java.
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Cache Ivy (jars Hudi / S3A / Kafka téléchargés au premier lancement)
RUN mkdir -p /home/airflow/.ivy2 /opt/adia11 \
    && chown -R airflow /home/airflow/.ivy2 /opt/adia11

# On repasse à l'utilisateur normal d'Airflow (bonne pratique : ne pas tout faire en root).
USER airflow
# mlflow-skinny : client MLflow léger utilisé par spark/jobs/tracking.py (suivi des expériences, optionnel).
# Version compatible avec les dépendances d'Airflow 2.9.3 (vérifiée avec ses fichiers de contraintes).
RUN pip install --no-cache-dir pyspark==3.5.1 minio==7.2.7 mlflow-skinny==2.16.2
# Les messages Python apparaissent tout de suite dans « docker compose logs » (pas de mise en mémoire tampon).
ENV PYTHONUNBUFFERED=1
