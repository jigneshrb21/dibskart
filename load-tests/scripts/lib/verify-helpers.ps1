Set-StrictMode -Version Latest

function Invoke-LoadDockerCommand {
    param(
        [Parameter(Mandatory = $true)][string[]]$Arguments,
        [Parameter(Mandatory = $true)][string]$Context,
        [string]$StdIn = $null
    )

    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        if ($null -ne $StdIn) {
            $output = @($StdIn | & docker @Arguments 2>&1)
        } else {
            $output = @(& docker @Arguments 2>&1)
        }
        $exitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEap
    }

    $lines = @($output | ForEach-Object {
        if ($_ -is [System.Management.Automation.ErrorRecord]) {
            "$($_.Exception.Message)"
        } else {
            "$_"
        }
    })
    if ($exitCode -ne 0) {
        $joined = ($lines -join "`n").Trim()
        throw "$Context FAILED (exit code $exitCode): $joined"
    }
    return $lines
}

function Invoke-LoadPsqlScalarCount {
    param(
        [Parameter(Mandatory = $true)][string]$PgContainer,
        [Parameter(Mandatory = $true)][string]$DbUser,
        [Parameter(Mandatory = $true)][string]$DbName,
        [Parameter(Mandatory = $true)][string]$Query,
        [Parameter(Mandatory = $true)][string]$Context
    )

    $lines = Invoke-LoadDockerCommand `
        -Arguments @("exec", $PgContainer, "psql", "-U", $DbUser, "-d", $DbName, "-v", "ON_ERROR_STOP=1", "-tAc", $Query) `
        -Context $Context

    $nonEmpty = @($lines | ForEach-Object { $_.Trim() } | Where-Object { $_ -ne "" })
    if ($nonEmpty.Count -ne 1 -or $nonEmpty[0] -notmatch '^\d+$') {
        $raw = ($lines -join "`n").Trim()
        throw "$Context returned unreadable count output: '$raw'"
    }
    return [int64]$nonEmpty[0]
}

function Get-LoadKafkaGroupLag {
    param(
        [Parameter(Mandatory = $true)][string]$KafkaContainer,
        [Parameter(Mandatory = $true)][string]$Group,
        [string]$Bootstrap = "127.0.0.1:29092"
    )

    $lines = Invoke-LoadDockerCommand `
        -Arguments @("exec", $KafkaContainer, "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", $Bootstrap, "--describe", "--group", $Group) `
        -Context "Kafka consumer lag check for group '$Group' on container '$KafkaContainer'"

    $parsedPartitions = 0
    $lagSum = [int64]0
    foreach ($line in $lines) {
        $trimmed = $line.Trim()
        if ($trimmed -eq "") { continue }
        # Skip known Kafka CLI header/warning lines about active reassignment.
        if ($trimmed -match '^GROUP\s+TOPIC\s+PARTITION\s+CURRENT-OFFSET\s+LOG-END-OFFSET\s+LAG') { continue }
        if ($trimmed -match '^Consumer group .* has no active members\.') { continue }
        if ($trimmed -match '^Error:' -or $trimmed -match 'Exception' -or $trimmed -match 'TimedOut') {
            throw "Kafka lag output error for group '$Group': $trimmed"
        }
        $cols = @($trimmed -split '\s+' | Where-Object { $_ -ne "" })
        if ($cols.Count -lt 6 -or $cols[0] -ne $Group -or $cols[2] -notmatch '^\d+$' -or $cols[5] -notmatch '^\d+$') {
            throw "Unreadable Kafka lag line for group '$Group': '$trimmed'"
        }
        $lagSum += [int64]$cols[5]
        $parsedPartitions++
    }

    if ($parsedPartitions -eq 0) {
        $raw = ($lines -join "`n").Trim()
        throw "Kafka lag check for group '$Group' parsed 0 partitions (unreadable or empty): '$raw'"
    }
    return $lagSum
}

function Get-LoadKafkaTopicMessageCount {
    param(
        [Parameter(Mandatory = $true)][string]$KafkaContainer,
        [Parameter(Mandatory = $true)][string]$Topic,
        [string]$Bootstrap = "127.0.0.1:29092"
    )

    $lines = Invoke-LoadDockerCommand `
        -Arguments @("exec", $KafkaContainer, "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", $Bootstrap, "--topic", $Topic, "--time", "-1") `
        -Context "Kafka offset check for topic '$Topic' on container '$KafkaContainer'"

    $parsedPartitions = 0
    $total = [int64]0
    foreach ($line in $lines) {
        $trimmed = $line.Trim()
        if ($trimmed -eq "") { continue }
        if ($trimmed -notmatch '^([^:]+):(\d+):(\d+)$') {
            throw "Unreadable Kafka offset line for topic '$Topic': '$trimmed'"
        }
        if ($matches[1] -ne $Topic) {
            throw "Unexpected topic name '$($matches[1])' in offset output for '$Topic': '$trimmed'"
        }
        $total += [int64]$matches[3]
        $parsedPartitions++
    }

    if ($parsedPartitions -eq 0) {
        $raw = ($lines -join "`n").Trim()
        throw "Kafka offset check for topic '$Topic' parsed 0 partitions (unreadable or empty): '$raw'"
    }
    return $total
}

function Invoke-LoadPsqlIntegrityRows {
    param(
        [Parameter(Mandatory = $true)][string]$PgContainer,
        [Parameter(Mandatory = $true)][string]$DbUser,
        [Parameter(Mandatory = $true)][string]$DbName,
        [Parameter(Mandatory = $true)][string]$Sql,
        [Parameter(Mandatory = $true)][string[]]$ExpectedChecks
    )

    $lines = Invoke-LoadDockerCommand `
        -Arguments @("exec", "-i", $PgContainer, "psql", "-U", $DbUser, "-d", $DbName, "-v", "ON_ERROR_STOP=1", "-At", "-F", "|") `
        -StdIn $Sql `
        -Context "SQL integrity check on container '$PgContainer'"

    $results = @{}
    foreach ($row in $lines) {
        $trimmed = $row.Trim()
        if ($trimmed -eq "") { continue }
        $parts = @($trimmed.Split('|'))
        if ($parts.Count -ne 2 -or $parts[0] -eq "" -or $parts[1] -notmatch '^\d+$') {
            throw "Unreadable SQL integrity row: '$trimmed'"
        }
        $results[$parts[0]] = [int64]$parts[1]
    }

    foreach ($checkName in $ExpectedChecks) {
        if (-not $results.ContainsKey($checkName)) {
            throw "SQL integrity output missing expected check '$checkName'."
        }
    }
    if ($results.Count -ne $ExpectedChecks.Count) {
        throw "SQL integrity output returned $($results.Count) checks, expected $($ExpectedChecks.Count)."
    }
    return $results
}
