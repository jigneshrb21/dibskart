param(
    [string[]]$Scenarios = @("02", "03", "04", "05", "06", "07", "10")
)

$ErrorActionPreference = "Stop"
Set-Location C:\dev\dibskart
. "$PSScriptRoot\scripts\lib\guard.ps1"

$env:LOAD_POSTGRES_DB = "dibskart_load"
$env:LOAD_POSTGRES_USER = "dibskart_load_user"
if ([string]::IsNullOrWhiteSpace($env:LOAD_POSTGRES_PASSWORD)) { throw "LOAD_POSTGRES_PASSWORD env var is required" }
$env:LOAD_KAFKA_PORT = "19092"
$env:LOAD_REDIS_PORT = "16379"
$env:LOAD_PROMETHEUS_PORT = "19090"
$env:LOAD_GRAFANA_PORT = "13000"
$env:LOAD_GRAFANA_ADMIN_USER = "admin"
if ([string]::IsNullOrWhiteSpace($env:LOAD_GRAFANA_ADMIN_PASSWORD)) { throw "LOAD_GRAFANA_ADMIN_PASSWORD env var is required" }
if ([string]::IsNullOrWhiteSpace($env:LOAD_JWT_SECRET) -or $env:LOAD_JWT_SECRET.Length -lt 32) { throw "LOAD_JWT_SECRET env var (at least 32 chars) is required" }
$env:LOAD_ADMIN_EMAIL = if ($env:LOAD_ADMIN_EMAIL) { $env:LOAD_ADMIN_EMAIL } else { "admin@dibskart.load" }
if ([string]::IsNullOrWhiteSpace($env:LOAD_ADMIN_PASSWORD)) { throw "LOAD_ADMIN_PASSWORD env var is required" }
if ([string]::IsNullOrWhiteSpace($env:LOAD_CUSTOMER_PASSWORD)) { throw "LOAD_CUSTOMER_PASSWORD env var is required" }

$resultsDir = Join-Path $PSScriptRoot "results"
New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null

function Run-K6([string]$ScriptName, [string]$SummaryName, [string[]]$ExtraEnv = @()) {
    $argsList = @(
        "run", "--rm",
        "--add-host", "host.docker.internal:host-gateway",
        "-v", "C:\dev\dibskart\load-tests\scripts:/scripts:ro",
        "-v", "C:\dev\dibskart\load-tests\results:/data",
        "-e", "API_BASE=http://host.docker.internal:18080",
        "-e", "MGMT_BASE=http://host.docker.internal:19091",
        "-e", "LOAD_CUSTOMER_PASSWORD=$($env:LOAD_CUSTOMER_PASSWORD)"
    )
    foreach ($kv in $ExtraEnv) {
        $argsList += @("-e", $kv)
    }
    $argsList += @("grafana/k6:0.56.0", "run", "--summary-export=/data/$SummaryName", "/scripts/$ScriptName")
    & docker @argsList
    return $LASTEXITCODE
}

function Assert-LoadAppAlive {
    $pidFile = Join-Path $resultsDir "load-app.pid"
    if (-not (Test-Path $pidFile)) { throw "load-app.pid missing during run!" }
    $pidVal = [int](Get-Content $pidFile -Raw).Trim()
    if (-not (Get-Process -Id $pidVal -ErrorAction SilentlyContinue)) {
        throw "Load-test JVM PID=$pidVal died unexpectedly during scenario!"
    }
    Write-Output "  [alive] Load-test JVM PID=$pidVal is still running."
}

function Clear-LoadRateLimitKeys {
    $raw = docker exec dibskart-load-redis redis-cli --scan --pattern "dibskart:ratelimit:*"
    if ($LASTEXITCODE -ne 0) { throw "Failed to scan rate-limit keys in dibskart-load-redis" }
    $keys = @($raw | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
    if ($keys.Count -gt 0) {
        $null = docker exec dibskart-load-redis redis-cli DEL $keys
        if ($LASTEXITCODE -ne 0) { throw "Failed to clear rate-limit keys in dibskart-load-redis" }
    }
}

Write-Output "=== Ensuring dibskart-load compose stack is healthy ==="
docker compose -p dibskart-load -f load-tests/docker-compose.load.yml up -d --wait
if ($LASTEXITCODE -ne 0) { throw "docker compose up failed" }

$statusReport = @()

try {
    $needRlOff = @($Scenarios | Where-Object { $_ -ne "10" }).Count -gt 0
    if ($needRlOff) {
        Write-Output "=== Starting load-test app with rate limiting OFF ==="
        & "$PSScriptRoot\start-load-app.ps1" -RateLimitEnabled "false"
        & "$PSScriptRoot\seed.ps1" -ProductCount 20 -ProductInitialStock 100000 -FlashSaleStock 500 -FlashSaleCap 200 -FlashSalePerUserLimit 2 -CustomerCount 120
    }

    foreach ($sc in $Scenarios) {
        if ($sc -eq "10") { continue }
        Write-Output ""
        Write-Output "================================================================"
        Write-Output "=== Running Scenario $sc ==="
        Write-Output "================================================================"
        $scriptMap = @{
            "02" = @{ File = "02-cached-reads.js"; Summary = "02-cached-reads-summary.json"; Writes = $false }
            "03" = @{ File = "03-uncached-search.js"; Summary = "03-uncached-search-summary.json"; Writes = $false }
            "04" = @{ File = "04-full-order-flow.js"; Summary = "04-full-order-flow-summary.json"; Writes = $true }
            "05" = @{ File = "05-flash-sale.js"; Summary = "05-flash-sale-summary.json"; Writes = $true }
            "06" = @{ File = "06-idempotency-duplicates.js"; Summary = "06-idempotency-duplicates-summary.json"; Writes = $true }
            "07" = @{ File = "07-stress-spike.js"; Summary = "07-stress-spike-summary.json"; Writes = $true }
        }
        $meta = $scriptMap[$sc]
        $k6Exit = Run-K6 -ScriptName $meta.File -SummaryName $meta.Summary
        Assert-LoadAppAlive
        Write-Output "Scenario $sc k6 exit code: $k6Exit (0=thresholds passed, 99=threshold breached)"
        $drainStatus = "skipped (read-only)"
        $integrityStatus = "skipped (read-only)"
        if ($meta.Writes) {
            & "$PSScriptRoot\verify-drain.ps1" -TimeoutSeconds 180 -AllowedDltCount 0
            $drainStatus = "PASSED"
            & "$PSScriptRoot\verify-integrity.ps1"
            $integrityStatus = "PASSED"
        }
        $statusReport += "Scenario ${sc}: k6Exit=$k6Exit drain=$drainStatus integrity=$integrityStatus"
    }

    if ($Scenarios -contains "10") {
        Write-Output ""
        Write-Output "================================================================"
        Write-Output "=== Running Scenario 10 (rate limiting ENABLED) ==="
        Write-Output "================================================================"
        & "$PSScriptRoot\start-load-app.ps1" -RateLimitEnabled "true"
        # Reset rate-limit buckets in dibskart-load-redis so startup probe calls don't consume k6's login-ip budget.
        Clear-LoadRateLimitKeys
        # Pre-fetch a customer JWT before k6 exhausts the login-ip bucket.
        $seed = Get-Content (Join-Path $resultsDir "seed-data.json") -Raw | ConvertFrom-Json
        $rlEmail = $seed.customerEmails[0]
        $tokResp = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:18080/api/v1/auth/login" -ContentType "application/json" `
            -Body (@{ email = $rlEmail; password = $env:LOAD_CUSTOMER_PASSWORD } | ConvertTo-Json)
        $preToken = $tokResp.accessToken
        Clear-LoadRateLimitKeys
        $k6Exit = Run-K6 -ScriptName "10-rate-limit-check.js" -SummaryName "10-rate-limit-summary.json" -ExtraEnv @("RL_CHECKOUT_TOKEN=$preToken")
        Assert-LoadAppAlive
        Write-Output "Scenario 10 k6 exit code: $k6Exit"
        & "$PSScriptRoot\verify-drain.ps1" -TimeoutSeconds 90 -AllowedDltCount 0
        & "$PSScriptRoot\verify-integrity.ps1"
        $statusReport += "Scenario 10: k6Exit=$k6Exit drain=PASSED integrity=PASSED"
    }
} finally {
    & "$PSScriptRoot\stop-load-app.ps1"
}

Write-Output ""
Write-Output "=== Summary of scenario runs ==="
$statusReport | ForEach-Object { Write-Output "  $_" }
