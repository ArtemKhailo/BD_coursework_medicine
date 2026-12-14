<#
Міграція даних Medicine Catalog між двома локальними Docker-середовищами.
Початкові сервіси: mongos (27017), Elasticsearch (9200), Redis (6379).
Цільові сервіси: medicine-mongo-target (27028), Elasticsearch (9201), Redis (6380).
Без -Mode скрипт тільки перевіряє дані, не виконує записів.
#>
[CmdletBinding()]
param(
    [ValidateSet('verify', 'backup', 'restore-mongo', 'restore-elastic', 'copy-redis', 'all')]
    [string]$Mode = 'verify',
    [string]$Archive = "$env:USERPROFILE\Downloads\medicine-migration-backup\medicine-full.archive.gz",
    [switch]$WritesPaused,
    [string]$TargetElasticUrl = 'http://127.0.0.1:9201',
    [int]$BatchSize = 1000,
    [switch]$StrictMongo
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$Python = Join-Path $RepoRoot '.venv\Scripts\python.exe'
$SourceMongoContainer = 'mongos'
$TargetMongoContainer = 'medicine-mongo-target'
$SourceRedisContainer = 'medicine-redis'
$TargetRedisContainer = 'medicine-redis-target'
$TargetRedisHostname = 'medicine-redis-target'
$Index = 'medicines'
$Database = 'medicine'

function Invoke-NativeChecked {
    param([string]$Exe, [string[]]$Arguments)
    & $Exe @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "Команда '$Exe' завершилася з кодом $LASTEXITCODE."
    }
}

function Get-NativeChecked {
    param([string]$Exe, [string[]]$Arguments)
    $output = & $Exe @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "Команда '$Exe' завершилася з кодом $LASTEXITCODE."
    }
    return ($output | Out-String).Trim()
}

function Assert-Python {
    if (-not (Test-Path -LiteralPath $Python -PathType Leaf)) {
        throw "Не знайдено Python у .venv: $Python"
    }
}

function Assert-Docker {
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
        throw 'Не знайдено docker у PATH.'
    }
}

function Assert-MongoTargetEmpty {
    $count = Get-NativeChecked 'docker' @(
        'exec', $TargetMongoContainer, 'mongosh', '--quiet',
        '--eval', "db.getSiblingDB('$Database').getCollectionNames().length"
    )
    if ($count -ne '0') {
        throw "У цільовій MongoDB уже є колекції ($count). Відновлення скасовано, щоб не зачепити дані."
    }
}

function Assert-ElasticTargetEmpty {
    $url = $TargetElasticUrl.TrimEnd('/')
    $indices = @(Invoke-RestMethod -Uri "$url/_cat/indices?format=json&h=index" -TimeoutSec 20)
    if (@($indices | Where-Object { $_.index -eq $Index }).Count -gt 0) {
        throw "На $url уже існує індекс '$Index'. Індексацію скасовано, щоб не перезаписувати дані."
    }
}

function Backup-Mongo {
    if (-not $WritesPaused) {
        throw "Перед дампом шардованої MongoDB треба призупинити всі записи й передати -WritesPaused. Скрипт не може гарантувати це автоматично."
    }
    $backupDir = Split-Path -Parent $Archive
    if (-not (Test-Path -LiteralPath $backupDir)) {
        New-Item -ItemType Directory -Path $backupDir -Force | Out-Null
    }
    # Для нової копії використовуємо унікальну назву, не переписуємо старий архів.
    $stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
    $hostArchive = Join-Path $backupDir "medicine-full-$stamp.archive.gz"
    $remoteArchive = "/tmp/medicine-full-$stamp.archive.gz"
    $balancerState = Get-NativeChecked 'docker' @(
        'exec', $SourceMongoContainer, 'mongosh', '--quiet',
        '--eval', 'sh.getBalancerState()'
    )
    $restartBalancer = ($balancerState -eq 'true')
    try {
        if ($restartBalancer) {
            Write-Host 'Призупиняємо balancer початкового кластера...'
            Invoke-NativeChecked 'docker' @('exec', $SourceMongoContainer, 'mongosh', '--quiet', '--eval', 'sh.stopBalancer()')
        }
        Write-Host 'Створюємо BSON-дамп бази medicine...'
        Invoke-NativeChecked 'docker' @(
            'exec', $SourceMongoContainer, 'mongodump',
            '--db', $Database, '--gzip', "--archive=$remoteArchive"
        )
        Invoke-NativeChecked 'docker' @('cp', "${SourceMongoContainer}:$remoteArchive", $hostArchive)
        if (-not (Test-Path -LiteralPath $hostArchive -PathType Leaf)) {
            throw 'Не знайдено скопійований дамп.'
        }
        Write-Host "Резервна копія: $hostArchive"
    }
    finally {
        if ($restartBalancer) {
            Write-Host 'Повертаємо balancer до початкового стану...'
            Invoke-NativeChecked 'docker' @('exec', $SourceMongoContainer, 'mongosh', '--quiet', '--eval', 'sh.startBalancer()')
        }
    }
}

function Restore-Mongo {
    Assert-MongoTargetEmpty
    $resolved = Resolve-Path -LiteralPath $Archive -ErrorAction Stop
    if ((Get-Item -LiteralPath $resolved.Path).Length -le 0) { throw 'Архів порожній.' }
    Write-Host "Відновлюємо MongoDB з: $($resolved.Path)"
    Invoke-NativeChecked 'docker' @('cp', $resolved.Path, "${TargetMongoContainer}:/tmp/migrate-medicine.archive.gz")
    Invoke-NativeChecked 'docker' @(
        'exec', $TargetMongoContainer, 'mongorestore',
        '--gzip', '--archive=/tmp/migrate-medicine.archive.gz',
        '--nsInclude=medicine.*', '--stopOnError'
    )
    Write-Host 'MongoDB відновлено. Дані необхідно перевірити через -Mode verify.'
}

function Restore-Elastic {
    Assert-Python
    Assert-ElasticTargetEmpty
    $loader = Join-Path $RepoRoot 'scripts\load_elastic.py'
    if (-not (Test-Path -LiteralPath $loader -PathType Leaf)) {
        throw "Не знайдено $loader"
    }
    $oldUrl = [Environment]::GetEnvironmentVariable('ELASTIC_URL', 'Process')
    try {
        # load_elastic.py уже бере ELASTIC_URL через load_settings().
        $env:ELASTIC_URL = $TargetElasticUrl
        Push-Location $RepoRoot
        try {
            Invoke-NativeChecked $Python @($loader, '--batch', "$BatchSize")
        }
        finally {
            Pop-Location
        }
    }
    finally {
        if ($null -eq $oldUrl) {
            Remove-Item Env:ELASTIC_URL -ErrorAction SilentlyContinue
        } else {
            $env:ELASTIC_URL = $oldUrl
        }
    }
}

function Copy-Redis {
    # --scan може повернути багато рядків; зберігаємо їх окремими ключами.
    $keys = @(& docker exec $SourceRedisContainer redis-cli --scan)
    if ($LASTEXITCODE -ne 0) { throw 'Помилка redis-cli --scan.' }
    if ($keys.Count -eq 0 -or ($keys.Count -eq 1 -and [string]::IsNullOrWhiteSpace($keys[0]))) {
        Write-Host 'У вихідному Redis немає активних ключів. Це нормально для тимчасового кешу.'
        return
    }
    $copied = 0
    $skipped = 0
    foreach ($keyRaw in $keys) {
        $key = [string]$keyRaw
        if ([string]::IsNullOrWhiteSpace($key)) { continue }
        # Існуючі ключі цільового Redis не перезаписуємо.
        $exists = Get-NativeChecked 'docker' @(
            'exec', $TargetRedisContainer, 'redis-cli', 'EXISTS', $key
        )
        if ($exists -eq '1') { $skipped++; continue }
        $result = Get-NativeChecked 'docker' @(
            'exec', $SourceRedisContainer, 'redis-cli',
            'MIGRATE', $TargetRedisHostname, '6379', $key, '0', '5000', 'COPY'
        )
        if ($result -eq 'OK') {
            $copied++
        } elseif ($result -eq 'NOKEY') {
            # TTL міг закінчитися просто під час копіювання.
            $skipped++
        } else {
            throw "Не вдалося перенести ключ '$key': $result"
        }
    }
    Write-Host "Redis: скопійовано $copied, пропущено $skipped (TTL/наявні ключі)."
}

function Verify-Data {
    Assert-Python
    $mongoVerifier = Join-Path $RepoRoot 'scripts\verify_mongo_migration.py'
    $elasticVerifier = Join-Path $RepoRoot 'scripts\verify_elastic_migration.py'
    if (-not (Test-Path -LiteralPath $mongoVerifier -PathType Leaf)) {
        throw "Не знайдено перевірку MongoDB: $mongoVerifier"
    }
    if (-not (Test-Path -LiteralPath $elasticVerifier -PathType Leaf)) {
        throw "Не знайдено перевірку Elasticsearch: $elasticVerifier"
    }
    Push-Location $RepoRoot
    try {
        Write-Host '[1/3] Повна перевірка MongoDB: документи, індекси, SHA-256...'
        # Після запуску нового сайту журнали у цілі можуть збільшуватися.
        # Повний каталог перевіряємо суворо. Журнали: всі вихідні записи
        # обов'язково мають зберегтися незмінними; нові записи допустимі.
        $mongoArguments = @($mongoVerifier)
        if (-not $StrictMongo) {
            $mongoArguments += '--allow-target-extra-logs'
        }
        Invoke-NativeChecked $Python $mongoArguments
        Write-Host '[2/3] Повна перевірка Elasticsearch з підготовленим файлом...'
        Invoke-NativeChecked $Python @($elasticVerifier, '--url', $TargetElasticUrl)
        Write-Host '[3/3] Доступність нового Redis...'
        $pong = Get-NativeChecked 'docker' @('exec', $TargetRedisContainer, 'redis-cli', 'PING')
        if ($pong -ne 'PONG') { throw "Redis не відповів PONG: $pong" }
        $dbsize = Get-NativeChecked 'docker' @('exec', $TargetRedisContainer, 'redis-cli', 'DBSIZE')
        Write-Host "Redis: PONG, активних ключів зараз: $dbsize (TTL може завершитися)."
    }
    finally {
        Pop-Location
    }
    Write-Host 'Перевірка завершена успішно.'
}

Assert-Docker
if ($BatchSize -le 0) { throw 'BatchSize має бути додатним.' }
Write-Host "Проєкт: $RepoRoot"
Write-Host "Режим: $Mode"
switch ($Mode) {
    'verify' { Verify-Data }
    'backup' { Backup-Mongo }
    'restore-mongo' { Restore-Mongo }
    'restore-elastic' { Restore-Elastic }
    'copy-redis' { Copy-Redis }
    'all' {
        # Усі перевірки ДО першої операції запису: при заповнених цілях зупиняємось.
        Assert-MongoTargetEmpty
        Assert-ElasticTargetEmpty
        if (-not (Test-Path -LiteralPath $Archive -PathType Leaf)) {
            throw "Не знайдено архів: $Archive"
        }
        Restore-Mongo
        Restore-Elastic
        Copy-Redis
        Verify-Data
    }
}
