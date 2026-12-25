$ErrorActionPreference = 'Stop'
$desktop = $PSScriptRoot
$version = '45.8.2'
$archiveName = "electron-v$version-win32-x64.zip"
$build = Join-Path $desktop '.build'
$archive = Join-Path $build $archiveName
$checksum = Join-Path $build 'SHASUMS256.txt'
$release = Join-Path $desktop 'release\Backtest Engine'
New-Item -ItemType Directory -Path $build,(Join-Path $build 'temp') -Force | Out-Null
$env:TEMP = Join-Path $build 'temp'
$env:TMP = $env:TEMP

if (!(Test-Path -LiteralPath $archive)) {
    curl.exe --fail --location --retry 2 --output $archive "https://github.com/electron/electron/releases/download/v$version/$archiveName"
    if ($LASTEXITCODE -ne 0) { throw 'Electron download failed' }
}
if (!(Test-Path -LiteralPath $checksum)) {
    curl.exe --fail --location --retry 2 --output $checksum "https://github.com/electron/electron/releases/download/v$version/SHASUMS256.txt"
    if ($LASTEXITCODE -ne 0) { throw 'Electron checksum download failed' }
}
$line = Get-Content -LiteralPath $checksum | Where-Object { $_ -match ('^[a-fA-F0-9]{64}\s+\*?' + [regex]::Escape($archiveName) + '$') }
if (!$line) { throw 'Missing Electron archive checksum' }
$expected = ($line -split '\s+')[0]
if ((Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash -ne $expected) {
    throw 'Electron archive checksum mismatch'
}

if (!(Test-Path -LiteralPath (Join-Path $release 'Backtest Engine.exe'))) {
    if (Test-Path -LiteralPath $release) { throw 'Incomplete release directory exists; use a fresh directory' }
    New-Item -ItemType Directory -Path $release | Out-Null
    tar.exe -xf $archive -C $release
    if ($LASTEXITCODE -ne 0) { throw 'Electron extraction failed' }
    Rename-Item -LiteralPath (Join-Path $release 'electron.exe') -NewName 'Backtest Engine.exe'
}
$appDir = Join-Path $release 'resources\app'
New-Item -ItemType Directory -Path $appDir -Force | Out-Null
Copy-Item -LiteralPath (Join-Path $desktop 'package.json'),(Join-Path $desktop 'main.cjs'),(Join-Path $desktop 'backend.cjs') -Destination $appDir -Force
$backend = Join-Path $release 'resources\backend'
$web = Join-Path $backend 'web'
$datasetName = 'crypto_1m_2026-09-21_to_2026-12-21'
$dataset = Join-Path $release "resources\data\$datasetName"
New-Item -ItemType Directory -Path $backend,$web,$dataset -Force | Out-Null
Copy-Item -LiteralPath (Join-Path $build 'rust-target\release\backtest_chart_server.exe'),
    (Join-Path $build 'rust-target\release\scheduler_benchmark.exe'),
    (Join-Path $build 'backtest_gateway.exe') -Destination $backend -Force
Get-ChildItem -LiteralPath (Join-Path (Split-Path -Parent $desktop) 'web') -File |
    Copy-Item -Destination $web -Force
$source = Join-Path $desktop "data\$datasetName"
foreach ($file in Get-ChildItem -LiteralPath $source -File -Filter '*.parquet') {
    $target = Join-Path $dataset $file.Name
    if (!(Test-Path -LiteralPath $target) -or (Get-Item -LiteralPath $target).Length -ne $file.Length) {
        Copy-Item -LiteralPath $file.FullName -Destination $target -Force
    }
}
if ((Get-ChildItem -LiteralPath $dataset -File -Filter '*.parquet').Count -ne 100) {
    throw 'The packaged dataset must contain all 100 instruments'
}
Write-Output (Join-Path $release 'Backtest Engine.exe')
