Set-StrictMode -Version Latest

function Assert-LoadEnvironmentSafe {
    param(
        [Parameter(Mandatory = $true)][string]$DbUrl,
        [Parameter(Mandatory = $true)][string]$KafkaBootstrap,
        [Parameter(Mandatory = $true)][string]$RedisHost,
        [Parameter(Mandatory = $true)][int]$RedisPort,
        [Parameter(Mandatory = $true)][int]$ServerPort,
        [Parameter(Mandatory = $true)][int]$ManagementPort,
        [Parameter(Mandatory = $true)][int]$PrometheusPort,
        [Parameter(Mandatory = $true)][int]$GrafanaPort,
        [Parameter(Mandatory = $true)][string]$ComposeProject,
        [Parameter(Mandatory = $true)][string]$PgContainer,
        [Parameter(Mandatory = $true)][string]$KafkaContainer,
        [Parameter(Mandatory = $true)][string]$RedisContainer
    )

    $forbiddenPorts = @(5432, 9092, 6379, 8080, 9090, 9091, 3000)

    if ($DbUrl -notmatch ':15432/dibskart_load(\?|$)' -or $DbUrl -match ':5432/' -or $DbUrl -match '/dibskart(\?|$)') {
        throw "SAFETY ABORT: Database URL '$DbUrl' does not point strictly to the isolated load DB (15432/dibskart_load)."
    }
    if ($KafkaBootstrap -notmatch ':19092$' -or $KafkaBootstrap -match '(^|[^0-9])9092($|[^0-9])') {
        throw "SAFETY ABORT: Kafka bootstrap '$KafkaBootstrap' does not point strictly to the isolated load broker (19092)."
    }
    if ($RedisHost -notin @('127.0.0.1', 'localhost')) {
        throw "SAFETY ABORT: Redis host '$RedisHost' must be local for isolated load runs."
    }
    if ($RedisPort -ne 16379 -or $forbiddenPorts -contains $RedisPort) {
        throw "SAFETY ABORT: Redis port '$RedisPort' must be 16379."
    }
    if ($ServerPort -ne 18080 -or $forbiddenPorts -contains $ServerPort) {
        throw "SAFETY ABORT: SERVER_PORT '$ServerPort' must be 18080."
    }
    if ($ManagementPort -ne 19091 -or $forbiddenPorts -contains $ManagementPort) {
        throw "SAFETY ABORT: MANAGEMENT_PORT '$ManagementPort' must be 19091."
    }
    if ($PrometheusPort -ne 19090 -or $forbiddenPorts -contains $PrometheusPort) {
        throw "SAFETY ABORT: PROMETHEUS_PORT '$PrometheusPort' must be 19090."
    }
    if ($GrafanaPort -ne 13000 -or $forbiddenPorts -contains $GrafanaPort) {
        throw "SAFETY ABORT: GRAFANA_PORT '$GrafanaPort' must be 13000."
    }
    if ($ComposeProject -ne 'dibskart-load') {
        throw "SAFETY ABORT: Compose project '$ComposeProject' must be 'dibskart-load'."
    }
    foreach ($pair in @(
        @{ Name = $PgContainer; Expected = 'dibskart-load-postgres' },
        @{ Name = $KafkaContainer; Expected = 'dibskart-load-kafka' },
        @{ Name = $RedisContainer; Expected = 'dibskart-load-redis' }
    )) {
        if ($pair.Name -ne $pair.Expected) {
            throw "SAFETY ABORT: Container '$($pair.Name)' must be '$($pair.Expected)'."
        }
    }
}
