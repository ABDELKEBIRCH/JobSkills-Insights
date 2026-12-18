<#
.SYNOPSIS
  Ouvre l'interface MLflow sur un dossier local ./mlruns, SANS Docker (test de tracking.py).

.DESCRIPTION
  1. Lancer le pipeline avec le suivi local, par exemple depuis le notebook ou les tests :
         $env:MLFLOW_TRACKING_URI = "file:./mlruns"
  2. Lancer ce script : l'interface s'ouvre sur http://localhost:5001
     (port 5001 pour ne pas entrer en conflit avec le MLflow du Compose, sur 5000).
  Le dossier mlruns/ est ignoré par Git (.gitignore).
#>
param([int]$Port = 5001)

Set-Location (Split-Path $PSScriptRoot -Parent)

if (-not (Get-Command mlflow -ErrorAction SilentlyContinue)) {
    Write-Host "MLflow n'est pas installé. Lancer :  pip install mlflow" -ForegroundColor Red
    exit 1
}
if (-not (Test-Path ".\mlruns")) {
    Write-Host "Dossier mlruns introuvable : aucun run local pour l'instant." -ForegroundColor Yellow
    Write-Host "Lancer d'abord le pipeline avec  `$env:MLFLOW_TRACKING_URI = 'file:./mlruns'" -ForegroundColor Yellow
    exit 1
}

Write-Host "Interface MLflow : http://localhost:$Port   (Ctrl+C pour arrêter)" -ForegroundColor Cyan
mlflow ui --backend-store-uri ".\mlruns" --port $Port
