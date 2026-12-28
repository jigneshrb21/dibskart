param(
    [int]$ProductCount = 20,
    [int]$ProductInitialStock = 100000,
    [int]$FlashSaleStock = 500,
    [int]$FlashSaleCap = 200,
    [int]$FlashSalePerUserLimit = 2,
    [int]$CustomerCount = 20,
    [string]$SeedPrefix = "LD"
)

$ErrorActionPreference = "Stop"
. "$PSScriptRoot\scripts\lib\guard.ps1"

$apiBase = "http://127.0.0.1:18080"
$dbUrl = "jdbc:postgresql://127.0.0.1:15432/dibskart_load"
$kafkaBootstrap = "127.0.0.1:19092"
$redisHost = "127.0.0.1"
$redisPort = 16379
$serverPort = 18080
$mgmtPort = 19091
$promPort = 19090
$grafanaPort = 13000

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

$adminEmail = if ($env:LOAD_ADMIN_EMAIL) { $env:LOAD_ADMIN_EMAIL } else { "admin@dibskart.load" }
$adminPassword = $env:LOAD_ADMIN_PASSWORD
$customerPassword = $env:LOAD_CUSTOMER_PASSWORD
if ([string]::IsNullOrWhiteSpace($adminPassword)) { throw "LOAD_ADMIN_PASSWORD env var is required" }
if ([string]::IsNullOrWhiteSpace($customerPassword)) { throw "LOAD_CUSTOMER_PASSWORD env var is required" }

$resultsDir = Join-Path $PSScriptRoot "results"
New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null
$seedFile = Join-Path $resultsDir "seed-data.json"

$existing = $null
if (Test-Path $seedFile) {
    $existing = Get-Content $seedFile -Raw | ConvertFrom-Json
}

$adminLogin = Invoke-RestMethod -Method Post -Uri "$apiBase/api/v1/auth/login" -ContentType "application/json" `
    -Body (@{ email = $adminEmail; password = $adminPassword } | ConvertTo-Json)
$adminHdr = @{ Authorization = "Bearer $($adminLogin.accessToken)" }

function Find-ProductByName([string]$name) {
    $enc = [System.Uri]::EscapeDataString($name)
    $page = Invoke-RestMethod -Uri "$apiBase/api/v1/products?q=$enc&page=0&size=20"
    foreach ($item in $page.items) {
        if ($item.name -eq $name) { return $item }
    }
    return $null
}

$products = @()
for ($i = 1; $i -le $ProductCount; $i++) {
    $sku = "{0}-PROD-{1:D3}" -f $SeedPrefix, $i
    $name = "{0} Load Item {1:D3}" -f $SeedPrefix, $i
    $found = Find-ProductByName $name
    if ($null -eq $found) {
        $priceCents = 1000 + ($i * 250)
        $created = Invoke-RestMethod -Method Post -Uri "$apiBase/api/v1/products" -Headers $adminHdr -ContentType "application/json" `
            -Body (@{ sku = $sku; name = $name; description = "Synthetic load-test product $i"; priceCents = $priceCents; currency = "USD" } | ConvertTo-Json)
        $null = Invoke-RestMethod -Method Post -Uri "$apiBase/api/v1/inventory/$($created.id)/stock" -Headers $adminHdr -ContentType "application/json" `
            -Body (@{ quantity = $ProductInitialStock } | ConvertTo-Json)
        $products += [ordered]@{
            id = $created.id
            sku = $sku
            name = $name
            priceCents = $priceCents
            initialStock = $ProductInitialStock
            isFlashSale = $false
        }
    } else {
        $initStock = $ProductInitialStock
        if ($existing -and $existing.products) {
            $prev = $existing.products | Where-Object { $_.id -eq $found.id } | Select-Object -First 1
            if ($prev) { $initStock = [int]$prev.initialStock }
        }
        $products += [ordered]@{
            id = $found.id
            sku = $found.sku
            name = $found.name
            priceCents = $found.priceCents
            initialStock = $initStock
            isFlashSale = $false
        }
    }
}

$flashSku = "{0}-FLASH-001" -f $SeedPrefix
$flashName = "{0} Flash Deal 001" -f $SeedPrefix
$flashFound = Find-ProductByName $flashName
$flashProductId = $null
$flashSaleId = $null
if ($null -eq $flashFound) {
    $createdFlash = Invoke-RestMethod -Method Post -Uri "$apiBase/api/v1/products" -Headers $adminHdr -ContentType "application/json" `
        -Body (@{ sku = $flashSku; name = $flashName; description = "Synthetic flash sale product"; priceCents = 5000; currency = "USD" } | ConvertTo-Json)
    $null = Invoke-RestMethod -Method Post -Uri "$apiBase/api/v1/inventory/$($createdFlash.id)/stock" -Headers $adminHdr -ContentType "application/json" `
        -Body (@{ quantity = $FlashSaleStock } | ConvertTo-Json)
    $startsAt = (Get-Date).ToUniversalTime().AddMinutes(-1).ToString("yyyy-MM-ddTHH:mm:ssZ")
    $endsAt = (Get-Date).ToUniversalTime().AddHours(6).ToString("yyyy-MM-ddTHH:mm:ssZ")
    $sale = Invoke-RestMethod -Method Post -Uri "$apiBase/api/v1/flash-sales" -Headers $adminHdr -ContentType "application/json" `
        -Body (@{
            productId = $createdFlash.id
            salePriceCents = 1999
            startsAt = $startsAt
            endsAt = $endsAt
            saleQuantity = $FlashSaleCap
            perUserLimit = $FlashSalePerUserLimit
        } | ConvertTo-Json)
    $flashProductId = $createdFlash.id
    $flashSaleId = $sale.id
} else {
    $flashProductId = $flashFound.id
    if ($existing -and $existing.flashSale) {
        $flashSaleId = $existing.flashSale.saleId
    }
}

$products += [ordered]@{
    id = $flashProductId
    sku = $flashSku
    name = $flashName
    priceCents = 5000
    initialStock = $FlashSaleStock
    isFlashSale = $true
}

$customerEmails = @()
for ($i = 1; $i -le $CustomerCount; $i++) {
    $email = ("{0}-user-{1:D4}@dibskart.load" -f $SeedPrefix.ToLowerInvariant(), $i)
    try {
        $null = Invoke-RestMethod -Method Post -Uri "$apiBase/api/v1/auth/register" -ContentType "application/json" `
            -Body (@{ email = $email; password = $customerPassword } | ConvertTo-Json)
    } catch {
        $status = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { 0 }
        if ($status -ne 409) { throw }
    }
    $customerEmails += $email
}

$seedPayload = [ordered]@{
    seededAt = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    apiBase = $apiBase
    adminEmail = $adminEmail
    seedPrefix = $SeedPrefix
    products = $products
    flashSale = [ordered]@{
        saleId = $flashSaleId
        productId = $flashProductId
        saleQuantity = $FlashSaleCap
        perUserLimit = $FlashSalePerUserLimit
        initialStock = $FlashSaleStock
    }
    customerEmails = $customerEmails
}

# Store non-secret metadata only (no passwords or tokens), UTF-8 without BOM for k6 JSON.parse().
$json = $seedPayload | ConvertTo-Json -Depth 6
[System.IO.File]::WriteAllText($seedFile, $json, (New-Object System.Text.UTF8Encoding($false)))
Write-Output "Seeded $($products.Count) products (including 1 flash sale product), $($customerEmails.Count) customers -> $seedFile"
