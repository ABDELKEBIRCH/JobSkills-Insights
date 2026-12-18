<#
.SYNOPSIS
  Vérifie que chaque service de la plateforme ADIA-11 répond (à lancer avant une démonstration).
.EXAMPLE
  .\scripts\check_services.ps1
#>
$mlflowPort = if ($env:MLFLOW_PORT) { $env:MLFLOW_PORT } else { "5000" }

$checks = @(
    @{ Nom = "Kafka UI";          Url = "http://localhost:8082" },
    @{ Nom = "MinIO (santé)";     Url = "http://localhost:9000/minio/health/live" },
    @{ Nom = "MinIO (console)";   Url = "http://localhost:9001" },
    @{ Nom = "Spark UI streaming"; Url = "http://localhost:4040" },
    @{ Nom = "Airflow";           Url = "http://localhost:8080/health" },
    @{ Nom = "MLflow";            Url = "http://localhost:$mlflowPort/health" },
    @{ Nom = "Dashboard Streamlit"; Url = "http://localhost:8501/_stcore/health" }
)

$ko = 0
foreach ($c in $checks) {
    try {
        $r = Invoke-WebRequest -Uri $c.Url -UseBasicParsing -TimeoutSec 5
        Write-Host ("[ OK ] {0,-22} {1}  (HTTP {2})" -f $c.Nom, $c.Url, $r.StatusCode) -ForegroundColor Green
    } catch {
        Write-Host ("[ KO ] {0,-22} {1}" -f $c.Nom, $c.Url) -ForegroundColor Red
        $ko++
    }
}

Write-Host "`nConteneurs :" -ForegroundColor Cyan
docker compose ps --format "table {{.Name}}\t{{.Status}}"

if ($ko -gt 0) {
    Write-Host "`n$ko service(s) ne répondent pas. Journal : docker compose logs --tail 50 <service>" -ForegroundColor Yellow
    Write-Host "Rappel : Spark UI n'existe que tant que spark-streaming tourne ; le dashboard affiche « zone Gold vide » tant que le DAG n'a pas tourné (ce n'est pas une panne)." -ForegroundColor Yellow
    exit 1
}
Write-Host "`nTous les services répondent." -ForegroundColor Green
