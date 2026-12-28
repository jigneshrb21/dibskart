param(
    [int]$TimeoutSeconds = 90,
    [int]$AllowedDltCount = 0,
    [string]$PgContainer = "dibskart-load-postgres",
    [string]$KafkaContainer = "dibskart-load-kafka",
    [string]$RedisContainer = "dibskart-load-redis"
)

$ErrorActionPreference = "Stop"
. "$PSScriptRoot\scripts\lib\guard.ps1"
. "$PSScriptRoot\scripts\lib\verify-helpers.ps1"

$dbUser = if ($env:LOAD_POSTGRES_USER) { $env:LOAD_POSTGRES_USER } else { "dibskart_load_user" }
Assert-LoadEnvironmentSafe `
    -DbUrl "jdbc:postgresql://127.0.0.1:15432/dibskart_load" `
    -KafkaBootstrap "127.0.0.1:19092" `
    -RedisHost "127.0.0.1" `
    -RedisPort 16379 `
    -ServerPort 18080 `
    -ManagementPort 19091 `
    -PrometheusPort 19090 `
    -GrafanaPort 13000 `
    -ComposeProject "dibskart-load" `
    -PgContainer $PgContainer `
    -KafkaContainer $KafkaContainer `
    -RedisContainer $RedisContainer

$groups = @(
    "dibskart-order-activity",
    "dibskart-payment-processor",
    "dibskart-order-saga",
    "dibskart-notifications"
)
$dltTopics = @(
    "orders.events.DLT",
    "payments.requests.DLT",
    "payments.results.DLT",
    "notifications.DLT"
)

$deadline = (Get-Date).AddSeconds($TimeoutSeconds)
$outboxPending = [int64]-1
$pendingOrders = [int64]-1
$totalLag = [int64]-1

while ($true) {
    $outboxPending = Invoke-LoadPsqlScalarCount `
        -PgContainer $PgContainer `
        -DbUser $dbUser `
        -DbName "dibskart_load" `
        -Query "SELECT COUNT(*) FROM outbox_events WHERE status <> 'PUBLISHED';" `
        -Context "Outbox unpublished count query on '$PgContainer'"

    $pendingOrders = Invoke-LoadPsqlScalarCount `
        -PgContainer $PgContainer `
        -DbUser $dbUser `
        -DbName "dibskart_load" `
        -Query "SELECT COUNT(*) FROM orders WHERE status = 'PENDING_PAYMENT';" `
        -Context "Pending orders count query on '$PgContainer'"

    $lagSum = [int64]0
    foreach ($g in $groups) {
        $lagSum += Get-LoadKafkaGroupLag -KafkaContainer $KafkaContainer -Group $g -Bootstrap "127.0.0.1:29092"
    }
    $totalLag = $lagSum

    if ($outboxPending -eq 0 -and $pendingOrders -eq 0 -and $totalLag -eq 0) {
        break
    }
    if ((Get-Date) -ge $deadline) {
        break
    }
    Start-Sleep -Seconds 2
}

Write-Output "=== Drain verification (dibskart-load) ==="
Write-Output "  outbox unpublished : $outboxPending"
Write-Output "  orders PENDING_PAYMENT : $pendingOrders"
Write-Output "  total Kafka consumer lag : $totalLag"

$dltTotal = [int64]0
foreach ($topic in $dltTopics) {
    $topicCount = Get-LoadKafkaTopicMessageCount -KafkaContainer $KafkaContainer -Topic $topic -Bootstrap "127.0.0.1:29092"
    Write-Output "  DLT $topic messages : $topicCount"
    $dltTotal += $topicCount
}

if ($outboxPending -ne 0 -or $pendingOrders -ne 0 -or $totalLag -ne 0) {
    throw "DRAIN CHECK FAILED (outbox=$outboxPending, pendingOrders=$pendingOrders, totalLag=$totalLag)"
}
if ($dltTotal -gt $AllowedDltCount) {
    throw "UNEXPECTED DLT MESSAGES: $dltTotal (allowed=$AllowedDltCount)"
}
Write-Output "DRAIN CHECK PASSED."
