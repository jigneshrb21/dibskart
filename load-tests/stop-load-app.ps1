$ErrorActionPreference = "Stop"

$pidFile = Join-Path $PSScriptRoot "results\load-app.pid"
if (-not (Test-Path $pidFile)) {
    Write-Output "No load-app.pid file found."
    exit 0
}

$rawPid = (Get-Content $pidFile -Raw).Trim()
if ([string]::IsNullOrWhiteSpace($rawPid)) {
    Remove-Item $pidFile -ErrorAction SilentlyContinue
    exit 0
}

if ($rawPid -notmatch '^\d+$') {
    throw "SAFETY ABORT: Invalid PID content in ${pidFile}: '$rawPid'"
}

$targetPid = [int]$rawPid
$proc = Get-CimInstance Win32_Process -Filter "ProcessId = $targetPid" -ErrorAction SilentlyContinue
if (-not $proc) {
    Write-Output "Recorded load-app PID=$targetPid is not running."
    Remove-Item $pidFile -ErrorAction SilentlyContinue
    exit 0
}

if ($proc.Name -notmatch '^java(\.exe)?$' -or -not $proc.CommandLine -or $proc.CommandLine -notmatch 'dibskart-0\.1\.0-SNAPSHOT\.jar') {
    throw "SAFETY ABORT: PID=$targetPid ($($proc.Name)) does not match the Dibskart load-test JAR command line; refusing to stop it."
}

Stop-Process -Id $targetPid -Force
$exited = $false
for ($i = 0; $i -lt 40; $i++) {
    if (-not (Get-Process -Id $targetPid -ErrorAction SilentlyContinue)) {
        $exited = $true
        break
    }
    Start-Sleep -Milliseconds 250
}
if (-not $exited) {
    throw "Timed out waiting for load-test app PID=$targetPid to exit."
}

Remove-Item $pidFile -ErrorAction SilentlyContinue
Write-Output "Stopped only load-test app JVM PID=$targetPid"
