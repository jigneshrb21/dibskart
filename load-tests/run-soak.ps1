param(
    [string]$Duration = "30m"
)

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
$metricsFile = Join-Path $resultsDir "08-soak-metrics.jsonl"
$outLog = Join-Path $resultsDir "08-soak.out.log"
$errLog = Join-Path $resultsDir "08-soak.err.log"
Remove-Item $metricsFile -ErrorAction SilentlyContinue

function Query-PromValue([string]$PromQl) {
    $enc = [System.Uri]::EscapeDataString($PromQl)
    $resp = Invoke-RestMethod -Uri "http://127.0.0.1:19090/api/v1/query?query=$enc" -TimeoutSec 5
    if ($resp.status -ne "success" -or -not $resp.data.result -or @($resp.data.result).Count -eq 0) {
        return $null
    }
    return [double]$resp.data.result[0].value[1]
}

try {
    Write-Output "=== Starting load-test app (rate limiting OFF) for $Duration soak ==="
    & "$PSScriptRoot\start-load-app.ps1" -RateLimitEnabled "false"
    $appPid = [int](Get-Content (Join-Path $resultsDir "load-app.pid") -Raw).Trim()

    $k6Proc = Start-Process -FilePath "docker" `
        -ArgumentList @(
            "run", "--name", "dibskart-k6-soak", "--rm",
            "--add-host", "host.docker.internal:host-gateway",
            "-v", "C:\dev\dibskart\load-tests\scripts:/scripts:ro",
            "-v", "C:\dev\dibskart\load-tests\results:/data",
            "-e", "API_BASE=http://host.docker.internal:18080",
            "-e", "LOAD_CUSTOMER_PASSWORD=$($env:LOAD_CUSTOMER_PASSWORD)",
            "-e", "SOAK_DURATION=$Duration",
            "grafana/k6:0.56.0", "run", "--summary-export=/data/08-soak-summary.json", "/scripts/08-soak.js"
        ) `
        -PassThru -NoNewWindow `
        -RedirectStandardOutput $outLog `
        -RedirectStandardError $errLog

    Write-Output "Soak started (k6 wrapper PID=$($k6Proc.Id), app JVM PID=$appPid, duration=$Duration)"
    $sampleIndex = 0
    while (-not $k6Proc.HasExited) {
        $alive = $null -ne (Get-Process -Id $appPid -ErrorAction SilentlyContinue)
        if (-not $alive) {
            docker rm -f dibskart-k6-soak 2>$null | Out-Null
            throw "Load-test JVM PID=$appPid died during soak!"
        }
        $ts = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
        $heapUsed = $null; $outboxPending = $null; $kafkaLag = $null; $cpu = $null; $gcCount = $null
        try { $heapUsed = Query-PromValue 'sum(jvm_memory_used_bytes{area="heap"})' } catch {}
        try { $outboxPending = Query-PromValue 'max(dibskart_outbox_pending_count)' } catch {}
        try { $kafkaLag = Query-PromValue 'sum(dibskart_kafka_consumer_lag)' } catch {}
        try { $cpu = Query-PromValue 'process_cpu_usage' } catch {}
        try { $gcCount = Query-PromValue 'sum(jvm_gc_pause_seconds_count)' } catch {}
        $sample = [ordered]@{
            sample = $sampleIndex
            ts = $ts
            appPidAlive = $alive
            heapUsedBytes = $heapUsed
            outboxPending = $outboxPending
            kafkaLagSum = $kafkaLag
            processCpuUsage = $cpu
            gcPauseCount = $gcCount
        }
        Add-Content -Path $metricsFile -Value ($sample | ConvertTo-Json -Compress) -Encoding UTF8
        if ($sampleIndex % 5 -eq 0) {
            $heapMb = if ($null -ne $heapUsed) { [math]::Round($heapUsed / 1MB, 1) } else { "n/a" }
            Write-Output "  [sample $sampleIndex @ $ts] heap=${heapMb}MB outbox=$outboxPending lag=$kafkaLag cpu=$cpu"
        }
        $sampleIndex++
        Start-Sleep -Seconds 60
    }
    $k6Proc.WaitForExit()
    Write-Output "Soak k6 exit code: $($k6Proc.ExitCode)"
    Get-Content $outLog -Tail 45

    Write-Output "=== Verifying drain & exact SQL conservation after soak ==="
    & "$PSScriptRoot\verify-drain.ps1" -TimeoutSeconds 300 -AllowedDltCount 0
    & "$PSScriptRoot\verify-integrity.ps1"
} finally {
    & "$PSScriptRoot\stop-load-app.ps1"
}
