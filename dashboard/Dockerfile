# Image Python légère : le tableau de bord n'a pas besoin de Spark ni de Java.
FROM python:3.11-slim

# Dossier de travail dans le conteneur.
WORKDIR /app
# Streamlit (interface web), Plotly (graphiques), pandas/pyarrow (lecture des fichiers Parquet), s3fs (accès à MinIO).
RUN pip install --no-cache-dir streamlit==1.38.0 plotly==5.24.1 pandas pyarrow s3fs
# Copie le code du dossier dashboard/ (app.py) dans l'image.
COPY . /app
# Les messages s'affichent tout de suite dans « docker compose logs ».
ENV PYTHONUNBUFFERED=1

# Port interne de Streamlit ; le docker-compose le publie sur http://localhost:8501.
EXPOSE 8501
# Commande de démarrage : lance l'application. 0.0.0.0 = accessible depuis l'extérieur du conteneur.
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
