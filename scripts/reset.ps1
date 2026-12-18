<#
.SYNOPSIS
  Réinitialise proprement la plateforme ADIA-11 après une panne Docker connue.

.DESCRIPTION
  Pannes réglées (voir docs/depannage.md) :
    - cache Ivy corrompu : « Failed to find data source: kafka »
    - Airflow qui refuse de démarrer (fichier PID obsolète dans l'ancien conteneur)
  Par défaut les DONNÉES sont conservées (volumes minio-data et mlflow-data).
  Avec -Full, tout est supprimé : Bronze / Silver / Gold et runs MLflow repartent de zéro.

.EXAMPLE
  .\scripts\reset.ps1          # redémarrage propre, données conservées
  .\scripts\reset.ps1 -Full    # tout effacer et reconstruire
#>
param(
    [switch]$Full,     # supprime aussi les volumes de données
    [switch]$NoBuild   # ne reconstruit pas les images
)

$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)   # racine du projet (là où se trouve docker-compose.yml)

Write-Host "1/3  Arrêt et suppression des conteneurs..." -ForegroundColor Cyan
if ($Full) {
    docker compose down --remove-orphans -v        # -v : supprime aussi minio-data, ivy-cache, mlflow-data
} else {
    docker compose down --remove-orphans
    # Le cache Ivy (jars téléchargés) peut être corrompu par un arrêt brutal : on le recrée.
    docker volume rm adia11-bigdata_ivy-cache 2>$null | Out-Null
}

Write-Host "2/3  Démarrage de la plateforme..." -ForegroundColor Cyan
if ($NoBuild) { docker compose up -d } else { docker compose up -d --build }

Write-Host "3/3  État des services :" -ForegroundColor Cyan
docker compose ps
Write-Host "`nLe premier démarrage télécharge les jars (~5 min). Vérification : .\scripts\check_services.ps1" -ForegroundColor Yellow
