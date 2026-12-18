# Plateforme Docker Compose — vue d'ensemble

Un seul fichier, `docker-compose.yml`, démarre toute la plateforme : `docker compose up -d --build`.
Le projet Compose s'appelle `adia11-bigdata`, donc les volumes s'appellent `adia11-bigdata_<nom>`.

## 1. Les 9 services

| Service | Image / build | Port(s) | Rôle |
|---|---|---|---|
| `kafka` | `apache/kafka:3.7.0` (mode KRaft) | – | broker de messages, topic `offres` |
| `kafka-init` | `apache/kafka:3.7.0` | – | crée le topic (3 partitions) puis s'arrête (normal) |
| `kafka-ui` | `provectuslabs/kafka-ui` | 8082 | visualiser topics et messages |
| `producer` | build `./producer` | – | publie les offres : 4 000 en rafale, puis 3 msg/s |
| `minio` | `cgr.dev/chainguard/minio` | 9000, 9001 | Data Lake (S3) : Bronze, Silver, Gold |
| `spark-streaming` | build `./airflow` (image Spark + Airflow) | 4040 | Kafka → Bronze en continu |
| `airflow` | build `./airflow` | 8080 | lance chaque semaine Silver → qualité → Gold → ML |
| `mlflow` | build `./mlflow` | 5000 | suivi des expériences de clustering |
| `dashboard` | build `./dashboard` | 8501 | tableau de bord Streamlit |

`spark-streaming` et `airflow` partagent la même image `adia11/spark-airflow:1.0` (Java 17, PySpark 3.5.1).

## 2. Ordre de démarrage

```
kafka (healthy) ─► kafka-ui
kafka (healthy) ─► kafka-init (terminé) ─► producer
                                        ├► spark-streaming ◄─ minio
                                        └► airflow         ◄─ minio
minio ─► mlflow          minio ─► dashboard
```
Seuls `kafka` et `mlflow` ont un `healthcheck`. Les autres dépendances attendent seulement que le conteneur
soit démarré (`service_started`) : un service peut donc démarrer avant que MinIO soit prêt. `spark-streaming`
et `producer` ont `restart: unless-stopped` et redémarrent seuls s'ils échouent : le premier lancement peut
donc afficher quelques erreurs transitoires avant de se stabiliser.

## 3. Volumes

| Volume | Contenu | À savoir |
|---|---|---|
| `minio-data` | tout le Data Lake (Bronze, Silver, Gold, artefacts MLflow) | supprimé par `docker compose down -v` |
| `ivy-cache` | jars Spark téléchargés (Hudi, S3A, Kafka) | évite 5 min de téléchargement ; peut être corrompu par un arrêt brutal |
| `mlflow-data` | base SQLite de MLflow (runs, paramètres, métriques) | les artefacts, eux, sont dans MinIO |

Dossiers montés depuis le projet : `./spark` (lecture seule), `./airflow/dags`, `./dashboard`.

## 4. Variables communes

Le bloc `x-common-env` donne à `producer`, `spark-streaming`, `airflow` et `dashboard` : l'adresse de
MinIO, ses identifiants (`minioadmin`, valeurs de développement), le bucket `datalake` et le topic `offres`.
Le service `airflow` ajoute `MLFLOW_TRACKING_URI`. `.env.example` liste les variables facultatives.

## 5. Contextes de build

Seuls `producer/`, `airflow/`, `dashboard/` et `mlflow/` sont des contextes de build : le `.dockerignore`
de chacun évite d'envoyer caches Python et fichiers locaux à Docker.

## 6. Commandes utiles

| Action | Commande |
|---|---|
| Démarrer | `docker compose up -d --build` |
| État | `docker compose ps` |
| Journal d'un service | `docker compose logs -f --tail 50 spark-streaming` |
| Vérifier tous les services | `.\scripts\check_services.ps1` |
| Valider le fichier sans démarrer | `docker compose config --quiet` |
| Redémarrer un service | `docker compose restart airflow` |
| Arrêter (données conservées) | `docker compose down` |
| Tout effacer | `docker compose down -v` |
| Réinitialisation guidée | `.\scripts\reset.ps1` ou `.\scripts\reset.ps1 -Full` |

## 7. Ressources

La plateforme demande environ 6 Go de RAM libres. Sur une machine à 8 Go, `docker-compose.override.example.yml`
propose des limites mémoire par service et un `SPARK_DRIVER_MEMORY` réduit.

## 8. Points de vigilance

- MinIO a retiré ses images Docker Hub : le projet utilise l'image Chainguard, lancée en `user: "0:0"`
  pour éviter les problèmes de droits sur le volume. Si elle disparaît, remplacer la ligne `image:`.
- Les identifiants `minioadmin` et `admin / admin` sont des valeurs de développement, à ne pas réutiliser en production.
- Sous Windows, les données internes de Docker Desktop sont dans un disque virtuel (`docker_data.vhdx`) dont l'emplacement
  se règle dans *Settings > Resources > Advanced > Disk image location*.
