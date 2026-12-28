$ErrorActionPreference = "Stop"
Set-Location C:\dev\dibskart
. "$PSScriptRoot\scripts\lib\guard.ps1"

$env:LOAD_POSTGRES_DB = "dibskart_load"
$env:LOAD_POSTGRES_USER = "dibskart_load_user"
if ([string]::IsNullOrWhiteSpace($env:LOAD_POSTGRES_PASSWORD)) { throw "LOAD_POSTGRES_PASSWORD env var is required" }
if ([string]::IsNullOrWhiteSpace($env:LOAD_JWT_SECRET) -or $env:LOAD_JWT_SECRET.Length -lt 32) { throw "LOAD_JWT_SECRET env var (at least 32 chars) is required" }
$env:LOAD_ADMIN_EMAIL = if ($env:LOAD_ADMIN_EMAIL) { $env:LOAD_ADMIN_EMAIL } else { "admin@dibskart.load" }
if ([string]::IsNullOrWhiteSpace($env:LOAD_ADMIN_PASSWORD)) { throw "LOAD_ADMIN_PASSWORD env var is required" }
if ([string]::IsNullOrWhiteSpace($env:LOAD_CUSTOMER_PASSWORD)) { throw "LOAD_CUSTOMER_PASSWORD env var is required" }

$resultsDir = Join-Path $PSScriptRoot "results"
New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null

function Start-K6Job([string]$Mode, [string]$Duration, [string]$SummaryFile) {
    $cidName = "dibskart-k6-fail-$Mode"
    $prevEap = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    $null = docker rm -f $cidName 2>&1
    $ErrorActionPreference = $prevEap
    $out = Start-Process -FilePath "docker" `
        -ArgumentList @(
            "run", "--name", $cidName, "--rm",
            "--add-host", "host.docker.internal:host-gateway",
            "-v", "C:\dev\dibskart\load-tests\scripts:/scripts:ro",
            "-v", "C:\dev\dibskart\load-tests\results:/data",
            "-e", "API_BASE=http://host.docker.internal:18080",
            "-e", "LOAD_CUSTOMER_PASSWORD=$($env:LOAD_CUSTOMER_PASSWORD)",
            "-e", "FAILURE_MODE=$Mode",
            "-e", "FAILURE_DURATION=$Duration",
            "grafana/k6:0.56.0", "run", "--summary-export=/data/$SummaryFile", "/scripts/09-failures-under-load.js"
        ) `
        -PassThru -NoNewWindow `
        -RedirectStandardOutput (Join-Path $resultsDir "09-$Mode.out.log") `
        -RedirectStandardError (Join-Path $resultsDir "09-$Mode.err.log")
    return $out
}

try {
    Write-Output "=== Starting load-test app (rate limiting OFF) for Scenario 9 ==="
    & "$PSScriptRoot\start-load-app.ps1" -RateLimitEnabled "false"

    # 9A: Redis stop & restart under load
    Write-Output ""
    Write-Output "=== Scenario 9A: Stop & restart dibskart-load-redis under load ==="
    $p = Start-K6Job -Mode "redis" -Duration "50s" -SummaryFile "09-redis-summary.json"
    Start-Sleep -Seconds 10
    Write-Output "  Stopping dibskart-load-redis..."
    docker stop dibskart-load-redis | Out-Null
    Start-Sleep -Seconds 20
    Write-Output "  Starting dibskart-load-redis..."
    docker start dibskart-load-redis | Out-Null
    $p.WaitForExit()
    Write-Output "  9A k6 exit code: $($p.ExitCode)"
    Get-Content (Join-Path $resultsDir "09-redis.out.log") -Tail 35
    & "$PSScriptRoot\verify-drain.ps1" -TimeoutSeconds 120 -AllowedDltCount 0
    & "$PSScriptRoot\verify-integrity.ps1"

    # 9B: Kafka stop & restart under load
    Write-Output ""
    Write-Output "=== Scenario 9B: Stop & restart dibskart-load-kafka under load ==="
    $p = Start-K6Job -Mode "kafka" -Duration "60s" -SummaryFile "09-kafka-summary.json"
    Start-Sleep -Seconds 10
    Write-Output "  Stopping dibskart-load-kafka..."
    docker stop dibskart-load-kafka | Out-Null
    Start-Sleep -Seconds 20
    Write-Output "  Starting dibskart-load-kafka..."
    docker start dibskart-load-kafka | Out-Null
    # Wait for Kafka healthcheck before draining.
    $prevEap = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    for ($i = 0; $i -lt 45; $i++) {
        $st = "$(docker inspect --format '{{.State.Health.Status}}' dibskart-load-kafka 2>&1)".Trim()
        if ($LASTEXITCODE -eq 0 -and $st -eq "healthy") { break }
        Start-Sleep -Seconds 1
    }
    $ErrorActionPreference = $prevEap
    $p.WaitForExit()
    Write-Output "  9B k6 exit code: $($p.ExitCode)"
    Get-Content (Join-Path $resultsDir "09-kafka.out.log") -Tail 35
    & "$PSScriptRoot\verify-drain.ps1" -TimeoutSeconds 180 -AllowedDltCount 0
    & "$PSScriptRoot\verify-integrity.ps1"

    # 9C: Stop & restart ONLY the load-test app JVM under load
    Write-Output ""
    Write-Output "=== Scenario 9C: Stop & restart ONLY load-test app JVM under load ==="
    $p = Start-K6Job -Mode "app_restart" -Duration "60s" -SummaryFile "09-app-restart-summary.json"
    Start-Sleep -Seconds 10
    Write-Output "  Stopping ONLY load-test app JVM..."
    & "$PSScriptRoot\stop-load-app.ps1"
    Start-Sleep -Seconds 3
    Write-Output "  Restarting load-test app JVM..."
    & "$PSScriptRoot\start-load-app.ps1" -RateLimitEnabled "false"
    $p.WaitForExit()
    Write-Output "  9C k6 exit code: $($p.ExitCode)"
    Get-Content (Join-Path $resultsDir "09-app_restart.out.log") -Tail 35
    & "$PSScriptRoot\verify-drain.ps1" -TimeoutSeconds 180 -AllowedDltCount 0
    & "$PSScriptRoot\verify-integrity.ps1"
} finally {
    # Always guarantee load redis and kafka are running again if script aborted mid-way.
    $prevEap = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    docker start dibskart-load-redis 2>&1 | Out-Null
    docker start dibskart-load-kafka 2>&1 | Out-Null
    $ErrorActionPreference = $prevEap
    & "$PSScriptRoot\stop-load-app.ps1"
}
