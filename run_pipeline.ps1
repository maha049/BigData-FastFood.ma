# =============================================================================
# run_pipeline.ps1 - Exécute les Jalons 1 et 2 (Parties 1 à 6) de bout en bout.
#
# Prérequis : Docker Desktop démarré, PowerShell 7+ recommandé.
# Usage :
#     .\run_pipeline.ps1
#     .\run_pipeline.ps1 -N 50000        # nombre de commandes générées
#     .\run_pipeline.ps1 -SkipBuild      # ne pas reconstruire l'image
#     .\run_pipeline.ps1 -SkipStreaming  # ne faire que les Parties 1 à 4
# =============================================================================
[CmdletBinding()]
param(
    [int]$N = 50000,
    [switch]$SkipBuild,
    [switch]$SkipStreaming,
    [int]$StreamDuration = 600,
    [int]$StreamPause = 120
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$logs = Join-Path $PSScriptRoot "docs\logs"
New-Item -ItemType Directory -Force -Path $logs | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $PSScriptRoot "data") | Out-Null

function Invoke-Step {
    param(
        [string]$Title,
        [scriptblock]$Action
    )
    Write-Host ""
    Write-Host ("=" * 78) -ForegroundColor Cyan
    Write-Host $Title -ForegroundColor Cyan
    Write-Host ("=" * 78) -ForegroundColor Cyan
    & $Action
    if ($LASTEXITCODE -ne 0) {
        throw "Échec de l'étape : $Title (code $LASTEXITCODE)"
    }
}

function Wait-ForSpark {
    param([int]$Retries = 40)
    Write-Host "Attente du cluster Spark..." -ForegroundColor Yellow
    for ($i = 1; $i -le $Retries; $i++) {
        docker compose exec -T spark-master bash -lc "test -f /opt/spark/bin/spark-submit" 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) {
            docker compose ps --status running --format "{{.Service}}" 2>$null | Out-Null
            return
        }
        Start-Sleep -Seconds 3
    }
    throw "Le conteneur spark-master n'est pas prêt."
}

function Invoke-SparkScript {
    # PowerShell 5.1 transforme toute sortie stderr de Spark (log4j) en erreur
    # terminale quand $ErrorActionPreference = "Stop". On redirige donc via cmd,
    # qui ne fait pas cette distinction, puis on teste le code de retour.
    param(
        [string]$Script,
        [string[]]$ScriptArgs = @(),
        [string]$Log
    )
    $all = @("/opt/workspace/scripts/$Script") + $ScriptArgs
    $inner = "docker compose exec -T spark-master /opt/spark/bin/spark-submit " +
             "--master spark://spark-master:7077 " + ($all -join ' ')
    cmd /c "$inner 1> `"$Log`" 2>&1" | Out-Null
    $code = $LASTEXITCODE
    if ($code -ne 0) {
        throw "Échec de $Script (code $code) - voir $Log"
    }
    Get-Content -Path $Log -Tail 25
}

# ---------------------------------------------------------------------------
# 1. Démarrage de la plateforme
# ---------------------------------------------------------------------------
if (-not $SkipBuild) {
    Invoke-Step "1. Build de l'image Spark et démarrage des services" {
        docker compose build
        docker compose up -d
    }
} else {
    Invoke-Step "1. Démarrage des services (sans rebuild)" {
        docker compose up -d
    }
}

Wait-ForSpark
Start-Sleep -Seconds 5

Invoke-Step "1b. État des services" {
    docker compose ps
}

# ---------------------------------------------------------------------------
# 2. Génération de l'historique (50 000 commandes)
# ---------------------------------------------------------------------------
Invoke-Step "2. Génération de $N commandes (producer.py --mode file)" {
    docker compose exec -T jupyter python3 /opt/workspace/producer.py `
        --mode file --n $N --out /opt/workspace/data/orders_history.jsonl
}

# ---------------------------------------------------------------------------
# 3. Upload vers MinIO (couche Bronze)
# ---------------------------------------------------------------------------
Invoke-Step "3. Copie de l'historique vers MinIO (lake/bronze/history)" {
    docker compose exec -T minio-client mc cp /data/orders_history.jsonl `
        local/lake/bronze/history/orders_history.jsonl
    docker compose exec -T minio-client mc ls -r local/lake/
}

# ---------------------------------------------------------------------------
# 4. Exécution des Parties 1 à 4
# ---------------------------------------------------------------------------
$scripts = @(
    @{ Name = "partie1"; File = "partie1_cluster.py" },
    @{ Name = "partie2"; File = "partie2_rdd.py" },
    @{ Name = "partie3"; File = "partie3_sql.py" },
    @{ Name = "partie4"; File = "partie4_graphframes.py" }
)

foreach ($s in $scripts) {
    $log = Join-Path $logs ("{0}.log" -f $s.Name)
    Invoke-Step ("4. Exécution de {0}" -f $s.File) {
        Invoke-SparkScript -Script $s.File -Log $log
    }
    Write-Host ("   -> log : {0}" -f $log) -ForegroundColor Green
}

# ---------------------------------------------------------------------------
# 5. Parties 5 et 6 : streaming Kafka -> Bronze -> Silver -> Gold Delta
# ---------------------------------------------------------------------------
if (-not $SkipStreaming) {
    Invoke-Step "5. Démarrage du producteur Kafka (20 événements/s)" {
        docker compose exec -d jupyter python3 -u /opt/workspace/producer.py `
            --mode kafka --rate 20 --duration 1700
        Start-Sleep -Seconds 5
    }

    $streamScripts = @(
        @{ Name = "partie5"; File = "partie5_streaming.py"; Args = @("--duration", "90", "--reset") },
        @{ Name = "partie6"; File = "partie6_pipeline.py"; Args = @("--duration", "$StreamDuration", "--pause", "$StreamPause", "--reset") }
    )

    foreach ($s in $streamScripts) {
        $log = Join-Path $logs ("{0}.log" -f $s.Name)
        Invoke-Step ("5. Exécution de {0}" -f $s.File) {
            Invoke-SparkScript -Script $s.File -ScriptArgs $s.Args -Log $log
        }
        Write-Host ("   -> log : {0}" -f $log) -ForegroundColor Green
    }
}

# ---------------------------------------------------------------------------
# 6. Relevé final du bucket
# ---------------------------------------------------------------------------
Invoke-Step "6. Contenu final du bucket lake" {
    docker compose exec -T minio-client mc ls -r local/lake/
    docker compose exec -T minio-client du -sh local/lake/
}

Write-Host ""
Write-Host "Jalons 1 et 2 terminés." -ForegroundColor Green
Write-Host "  Spark Master UI : http://localhost:18081" -ForegroundColor Green
Write-Host "  Spark History   : http://localhost:18080" -ForegroundColor Green
Write-Host "  MinIO Console   : http://localhost:9001 (minioadmin/minioadmin)" -ForegroundColor Green
Write-Host "  Jupyter Lab     : http://localhost:8888" -ForegroundColor Green
