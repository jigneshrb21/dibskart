param(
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

$seedFile = Join-Path $PSScriptRoot "results\seed-data.json"
if (-not (Test-Path $seedFile)) {
    throw "Missing seed file: $seedFile"
}
$seed = Get-Content $seedFile -Raw | ConvertFrom-Json
if (-not $seed.products -or @($seed.products).Count -eq 0) {
    throw "Seed file '$seedFile' has no products."
}

$valuesRows = (@($seed.products) | ForEach-Object {
    "('$($_.id)'::uuid, $([long]$_.initialStock))"
}) -join ", "

$sql = @"
WITH expected_stock(product_id, initial_stock) AS (
    VALUES $valuesRows
),
active_units AS (
    SELECT oi.product_id, COALESCE(SUM(oi.quantity), 0) AS committed_qty
    FROM order_items oi
    JOIN orders o ON o.id = oi.order_id
    WHERE o.status IN ('PENDING_PAYMENT', 'CONFIRMED')
    GROUP BY oi.product_id
),
stock_mismatches AS (
    SELECT e.product_id,
           e.initial_stock,
           COALESCE(i.available_quantity, 0) AS available_qty,
           COALESCE(a.committed_qty, 0) AS committed_qty
    FROM expected_stock e
    LEFT JOIN inventory i ON i.product_id = e.product_id
    LEFT JOIN active_units a ON a.product_id = e.product_id
    WHERE e.initial_stock <> (COALESCE(i.available_quantity, 0) + COALESCE(a.committed_qty, 0))
),
flash_sale_active AS (
    SELECT oi.flash_sale_id, COALESCE(SUM(oi.quantity), 0) AS committed_qty
    FROM order_items oi
    JOIN orders o ON o.id = oi.order_id
    WHERE oi.flash_sale_id IS NOT NULL
      AND o.status IN ('PENDING_PAYMENT', 'CONFIRMED')
    GROUP BY oi.flash_sale_id
),
flash_sale_mismatches AS (
    SELECT fs.id, fs.reserved_quantity, COALESCE(fa.committed_qty, 0) AS committed_qty, fs.sale_quantity
    FROM flash_sales fs
    LEFT JOIN flash_sale_active fa ON fa.flash_sale_id = fs.id
    WHERE fs.reserved_quantity <> COALESCE(fa.committed_qty, 0)
       OR fs.reserved_quantity > fs.sale_quantity
       OR fs.reserved_quantity < 0
),
user_sale_active AS (
    SELECT oi.flash_sale_id, o.user_id, COALESCE(SUM(oi.quantity), 0) AS committed_qty
    FROM order_items oi
    JOIN orders o ON o.id = oi.order_id
    WHERE oi.flash_sale_id IS NOT NULL
      AND o.status IN ('PENDING_PAYMENT', 'CONFIRMED')
    GROUP BY oi.flash_sale_id, o.user_id
),
user_sale_mismatches AS (
    SELECT fsup.flash_sale_id, fsup.user_id, fsup.reserved_quantity, COALESCE(ua.committed_qty, 0) AS committed_qty, fs.per_user_limit
    FROM flash_sale_user_purchases fsup
    JOIN flash_sales fs ON fs.id = fsup.flash_sale_id
    LEFT JOIN user_sale_active ua ON ua.flash_sale_id = fsup.flash_sale_id AND ua.user_id = fsup.user_id
    WHERE fsup.reserved_quantity <> COALESCE(ua.committed_qty, 0)
       OR fsup.reserved_quantity > fs.per_user_limit
       OR fsup.reserved_quantity < 0
),
user_sale_missing_rows AS (
    SELECT ua.flash_sale_id, ua.user_id, ua.committed_qty
    FROM user_sale_active ua
    LEFT JOIN flash_sale_user_purchases fsup
        ON fsup.flash_sale_id = ua.flash_sale_id AND fsup.user_id = ua.user_id
    WHERE fsup.user_id IS NULL
),
dup_orders AS (
    SELECT user_id, idempotency_key, COUNT(*) AS cnt
    FROM orders
    GROUP BY user_id, idempotency_key
    HAVING COUNT(*) > 1
),
dup_payments AS (
    SELECT order_id, COUNT(*) AS cnt FROM payments GROUP BY order_id HAVING COUNT(*) > 1
),
dup_refunds AS (
    SELECT order_id, COUNT(*) AS cnt FROM payment_refunds GROUP BY order_id HAVING COUNT(*) > 1
)
SELECT 'negative_stock' AS check_name, COUNT(*) AS violations FROM inventory WHERE available_quantity < 0
UNION ALL SELECT 'stock_conservation_mismatch', COUNT(*) FROM stock_mismatches
UNION ALL SELECT 'flash_sale_conservation_mismatch', COUNT(*) FROM flash_sale_mismatches
UNION ALL SELECT 'flash_sale_user_mismatch', COUNT(*) FROM user_sale_mismatches
UNION ALL SELECT 'flash_sale_user_missing_row', COUNT(*) FROM user_sale_missing_rows
UNION ALL SELECT 'duplicate_orders', COUNT(*) FROM dup_orders
UNION ALL SELECT 'duplicate_payments', COUNT(*) FROM dup_payments
UNION ALL SELECT 'duplicate_refunds', COUNT(*) FROM dup_refunds;
"@

$expectedChecks = @(
    "negative_stock",
    "stock_conservation_mismatch",
    "flash_sale_conservation_mismatch",
    "flash_sale_user_mismatch",
    "flash_sale_user_missing_row",
    "duplicate_orders",
    "duplicate_payments",
    "duplicate_refunds"
)

Write-Output "=== Running exact SQL conservation & integrity checks on $PgContainer ==="
$results = Invoke-LoadPsqlIntegrityRows `
    -PgContainer $PgContainer `
    -DbUser $dbUser `
    -DbName "dibskart_load" `
    -Sql $sql `
    -ExpectedChecks $expectedChecks

$failed = $false
foreach ($name in $expectedChecks) {
    $violations = $results[$name]
    Write-Output "  $name : $violations"
    if ($violations -ne 0) { $failed = $true }
}

if ($failed) {
    throw "INTEGRITY CHECK FAILED!"
}
Write-Output "ALL SQL INTEGRITY & CONSERVATION CHECKS PASSED (0 violations)."
