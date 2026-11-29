# Serveur de suivi des expériences MLflow (interface sur http://localhost:5000).
# - métadonnées (runs, paramètres, métriques) : base SQLite dans le volume mlflow-data
# - artefacts (CSV, modèles Spark)            : bucket MinIO « datalake », dossier mlflow/
# boto3 est nécessaire côté serveur pour parler à MinIO (protocole S3).
FROM python:3.11-slim

# SQLAlchemy est épinglé : MLflow 2.16.2 ne démarre pas avec SQLAlchemy >= 2.1 (testé).
RUN pip install --no-cache-dir mlflow==2.16.2 boto3==1.35.36 "sqlalchemy==2.0.36"

WORKDIR /mlflow
ENV PYTHONUNBUFFERED=1
EXPOSE 5000
