param(
    [ValidateSet("false", "true")]
    [string]$RateLimitEnabled = "false",
    [string]$JarPath = "C:\dev\dibskart\target\dibskart-0.1.0-SNAPSHOT.jar"
)

$ErrorActionPreference = "Stop"
. "$PSScriptRoot\scripts\lib\guard.ps1"

function Resolve-RealJavaExecutable {
    if ($env:JAVA_HOME) {
        $candidate = Join-Path $env:JAVA_HOME "bin\java.exe"
        if (Test-Path $candidate) {
            return (Resolve-Path $candidate).Path
        }
    }
    $all = @(Get-Command java -All -ErrorAction Stop | Where-Object { $_.Source -and (Test-Path $_.Source) })
    $direct = @($all | Where-Object { $_.Source -notmatch 'Common Files\\Oracle\\Java\\javapath' })
    if ($direct.Count -gt 0) {
        return $direct[0].Source
    }
    if ($all.Count -gt 0) {
        return $all[0].Source
    }
    throw "Could not locate java.exe"
}

$dbUrl = "jdbc:postgresql://127.0.0.1:15432/dibskart_load"
$dbUser = if ($env:LOAD_POSTGRES_USER) { $env:LOAD_POSTGRES_USER } else { "dibskart_load_user" }
$dbPass = $env:LOAD_POSTGRES_PASSWORD
if ([string]::IsNullOrWhiteSpace($dbPass)) { throw "LOAD_POSTGRES_PASSWORD env var is required" }

$kafkaBootstrap = "127.0.0.1:19092"
$redisHost = "127.0.0.1"
$redisPort = 16379
$serverPort = 18080
$mgmtPort = 19091
$promPort = 19090
$grafanaPort = 13000

$jwtSecret = $env:LOAD_JWT_SECRET
if ([string]::IsNullOrWhiteSpace($jwtSecret) -or $jwtSecret.Length -lt 32) {
    throw "LOAD_JWT_SECRET env var (at least 32 chars) is required"
}
$adminEmail = if ($env:LOAD_ADMIN_EMAIL) { $env:LOAD_ADMIN_EMAIL } else { "admin@dibskart.load" }
$adminPassword = $env:LOAD_ADMIN_PASSWORD
if ([string]::IsNullOrWhiteSpace($adminPassword)) { throw "LOAD_ADMIN_PASSWORD env var is required" }

Assert-LoadEnvironmentSafe `
    -DbUrl $dbUrl `
    -KafkaBootstrap $kafkaBootstrap `
    -RedisHost $redisHost `
    -RedisPort $redisPort `
    -ServerPort $serverPort `
    -ManagementPort $mgmtPort `
    -PrometheusPort $promPort `
    -GrafanaPort $grafanaPort `
    -ComposeProject "dibskart-load" `
    -PgContainer "dibskart-load-postgres" `
    -KafkaContainer "dibskart-load-kafka" `
    -RedisContainer "dibskart-load-redis"

if (-not (Test-Path $JarPath)) {
    throw "JAR not found at $JarPath. Run 'mvn -B -DskipTests package' first."
}
$resolvedJar = (Resolve-Path $JarPath).Path
$javaExe = Resolve-RealJavaExecutable

$resultsDir = Join-Path $PSScriptRoot "results"
New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null
$pidFile = Join-Path $resultsDir "load-app.pid"
$outLog = Join-Path $resultsDir "load-app.out.log"
$errLog = Join-Path $resultsDir "load-app.err.log"

# Stop previous load-test app PID only, if still running.
if (Test-Path $pidFile) {
    & "$PSScriptRoot\stop-load-app.ps1"
}

# Set every connection and app setting explicitly for the child JVM only.
$env:SPRING_DATASOURCE_URL = $dbUrl
$env:SPRING_DATASOURCE_USERNAME = $dbUser
$env:SPRING_DATASOURCE_PASSWORD = $dbPass
$env:KAFKA_BOOTSTRAP_SERVERS = $kafkaBootstrap
$env:REDIS_HOST = $redisHost
$env:REDIS_PORT = "$redisPort"
$env:SERVER_PORT = "$serverPort"
$env:MANAGEMENT_PORT = "$mgmtPort"
$env:JWT_SECRET = $jwtSecret
$env:JWT_EXPIRATION_SECONDS = if ($env:LOAD_JWT_EXPIRATION_SECONDS) { $env:LOAD_JWT_EXPIRATION_SECONDS } else { "900" }
$env:BOOTSTRAP_ADMIN_EMAIL = $adminEmail
$env:BOOTSTRAP_ADMIN_PASSWORD = $adminPassword
$env:DIBSKART_RATELIMIT_ENABLED = $RateLimitEnabled

# Ensure legacy/conflicting env vars cannot sneak in from parent shell.
Remove-Item Env:DIBSKART_RATE_LIMIT_ENABLED -ErrorAction SilentlyContinue

$jvmArgs = @()
if ($env:LOAD_JAVA_OPTS) {
    $jvmArgs += @($env:LOAD_JAVA_OPTS -split '\s+' | Where-Object { $_ -ne "" })
}
$jvmArgs += @("-jar", $resolvedJar)

$proc = Start-Process -FilePath $javaExe `
    -ArgumentList $jvmArgs `
    -PassThru `
    -NoNewWindow `
    -RedirectStandardOutput $outLog `
    -RedirectStandardError $errLog

# Resolve the real JVM process running our JAR (never record a wrapper/shim PID).
$realPid = $null
for ($i = 0; $i -lt 20; $i++) {
    $matches = @(Get-CimInstance Win32_Process -Filter "Name='java.exe'" -ErrorAction SilentlyContinue |
        Where-Object { $_.CommandLine -and $_.CommandLine.Contains($resolvedJar) })
    if ($matches.Count -gt 0) {
        # Prefer the direct spawned process if it already matches; otherwise the child matching jar.
        $directMatch = $matches | Where-Object { [int]$_.ProcessId -eq [int]$proc.Id } | Select-Object -First 1
        if ($directMatch) {
            $realPid = [int]$directMatch.ProcessId
        } else {
            $childMatch = $matches | Where-Object { [int]$_.ParentProcessId -eq [int]$proc.Id } | Select-Object -First 1
            if ($childMatch) {
                $realPid = [int]$childMatch.ProcessId
            } else {
                $realPid = [int]$matches[0].ProcessId
            }
        }
        break
    }
    Start-Sleep -Milliseconds 250
}

if ($null -eq $realPid) {
    Get-Content $errLog -Tail 40 -ErrorAction SilentlyContinue
    Get-Content $outLog -Tail 40 -ErrorAction SilentlyContinue
    throw "Failed to locate real JVM PID running $resolvedJar (launched PID=$($proc.Id))."
}

[System.IO.File]::WriteAllText($pidFile, "$realPid", (New-Object System.Text.UTF8Encoding($false)))
Write-Output "Started load-test app real JVM PID=$realPid (exe=$javaExe) on API=$serverPort MGMT=$mgmtPort DIBSKART_RATELIMIT_ENABLED=$RateLimitEnabled"

$ready = $false
for ($i = 0; $i -lt 90; $i++) {
    if (-not (Get-Process -Id $realPid -ErrorAction SilentlyContinue)) {
        Get-Content $errLog -Tail 40 -ErrorAction SilentlyContinue
        Get-Content $outLog -Tail 40 -ErrorAction SilentlyContinue
        throw "Load-test app JVM PID=$realPid exited prematurely."
    }
    try {
        $health = Invoke-RestMethod -Uri "http://127.0.0.1:$mgmtPort/actuator/health" -TimeoutSec 2
        if ($health.status -eq "UP") {
            $ready = $true
            break
        }
    } catch {}
    Start-Sleep -Seconds 1
}
if (-not $ready) {
    throw "Timed out waiting for load-test app health UP on port $mgmtPort"
}

# Cross-check PID written in Spring Boot log matches our saved real JVM PID.
$logPidLine = Select-String -Path $outLog -Pattern "INFO\s+(\d+)\s+---\s+\[dibskart\]" | Select-Object -First 1
if ($logPidLine -and $logPidLine.Matches[0].Groups[1].Value -ne "$realPid") {
    throw "PID mismatch: saved PID=$realPid but Spring Boot logged PID=$($logPidLine.Matches[0].Groups[1].Value)"
}
Write-Output "PROVEN: saved PID=$realPid matches Spring Boot logged JVM PID."

# Verify the exact rate-limit state live using 7 login probes for a nonexistent email (writes 0 DB rows).
$probeEmail = "rl-probe-$([guid]::NewGuid().ToString('N'))@dibskart.load"
$probeValue = "probe-$([guid]::NewGuid().ToString('N'))"
$probeBody = "{`"email`":`"$probeEmail`",`"password`":`"$probeValue`"}"
$statuses = @()
for ($i = 1; $i -le 7; $i++) {
    try {
        $resp = Invoke-WebRequest -Method Post -Uri "http://127.0.0.1:$serverPort/api/v1/auth/login" -ContentType "application/json" -Body $probeBody -UseBasicParsing -TimeoutSec 5
        $statuses += [int]$resp.StatusCode
    } catch {
        $statuses += [int]$_.Exception.Response.StatusCode
    }
}
$count429 = @($statuses | Where-Object { $_ -eq 429 }).Count
Write-Output "Rate-limit probe statuses (7 requests, nonexistent email): $($statuses -join ', ') (429 count=$count429)"

if ($RateLimitEnabled -eq "false" -and $count429 -ne 0) {
    throw "Expected rate limiting OFF (0 x 429), but saw $count429 x 429!"
}
if ($RateLimitEnabled -eq "true" -and $count429 -lt 1) {
    throw "Expected rate limiting ON (>= 1 x 429), but saw 0 x 429!"
}
Write-Output "PROVEN: rate limiting is $(if ($RateLimitEnabled -eq 'false') { 'OFF' } else { 'ON' }) on port $serverPort."

# Record proof of active TCP connections from this exact load-app JVM PID to isolated load ports (15432, 19092, 16379).
Write-Output "=== Proof of isolated load container connections (PID=$realPid) ==="
$conns = @(Get-NetTCPConnection -OwningProcess $realPid -State Established -ErrorAction SilentlyContinue |
    Where-Object { $_.RemotePort -in @(15432, 19092, 16379, 5432, 9092, 6379) } |
    Select-Object LocalAddress, LocalPort, RemoteAddress, RemotePort |
    Sort-Object RemotePort, LocalPort -Unique)
foreach ($c in $conns) {
    if ($c.RemotePort -in @(5432, 9092, 6379)) {
        throw "SAFETY ABORT: Load app PID=$realPid connected to normal port $($c.RemotePort)!"
    }
    Write-Output "  $($c.LocalAddress):$($c.LocalPort) -> $($c.RemoteAddress):$($c.RemotePort)"
}
$activePg = (docker exec dibskart-load-postgres psql -U $dbUser -d dibskart_load -v ON_ERROR_STOP=1 -tAc "SELECT COUNT(*) FROM pg_stat_activity WHERE datname='dibskart_load' AND application_name LIKE 'PostgreSQL JDBC Driver%';")
if ($LASTEXITCODE -ne 0) { throw "Failed to query dibskart-load-postgres active JDBC connections" }
Write-Output "  dibskart-load-postgres JDBC connections: $($activePg.Trim())"
$kafkaGroups = docker exec dibskart-load-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:29092 --list
if ($LASTEXITCODE -ne 0) { throw "Failed to list dibskart-load-kafka consumer groups" }
Write-Output "  dibskart-load-kafka consumer groups: $(($kafkaGroups | Where-Object { $_ }) -join ', ')"
$promTarget = (Invoke-RestMethod -Uri "http://127.0.0.1:$promPort/api/v1/targets").data.activeTargets |
    Where-Object { $_.labels.job -eq 'dibskart' }
if ($promTarget) {
    Write-Output "  dibskart-load-prometheus target: $($promTarget.scrapeUrl) (health=$($promTarget.health))"
}
