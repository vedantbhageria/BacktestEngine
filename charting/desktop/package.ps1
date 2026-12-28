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
$dataset = Join-Path $release 'resources\data\crypto\candles_1m'
New-Item -ItemType Directory -Path $backend,$dataset -Force | Out-Null
Copy-Item -LiteralPath (Join-Path $build 'rust-target\release\backtest_chart_server.exe') -Destination $backend -Force
# The dashboard inside the engine includes Apache Arrow.
Copy-Item -Path (Join-Path (Split-Path -Parent $desktop) 'web\arrow-*.txt') -Destination $backend -Force
# Files that earlier versions of this script placed here.
foreach ($old in 'backtest_gateway.exe','scheduler_benchmark.exe','web') {
    $path = Join-Path $backend $old
    if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path -Recurse -Force }
}
$source = Join-Path (Split-Path -Parent (Split-Path -Parent $desktop)) 'data\crypto\candles_1m'
foreach ($file in Get-ChildItem -LiteralPath $source -File -Recurse -Filter '*.parquet') {
    $folder = Join-Path $dataset $file.Directory.Name
    $target = Join-Path $folder $file.Name
    New-Item -ItemType Directory -Path $folder -Force | Out-Null
    if (!(Test-Path -LiteralPath $target) -or (Get-Item -LiteralPath $target).Length -ne $file.Length) {
        Copy-Item -LiteralPath $file.FullName -Destination $target -Force
    }
}
if ((Get-ChildItem -LiteralPath $dataset -Directory).Count -ne 100) {
    throw 'The packaged dataset must contain all 100 instruments'
}
# The packaged app has its own control panel. Never overwrite the user's copy.
$panel = Join-Path $release 'backtest.toml'
if (Test-Path -LiteralPath $panel) {
    # Earlier versions bundled the same candles in another folder.
    $text = [IO.File]::ReadAllText($panel)
    $moved = $text.Replace('"resources/data/crypto_1m_2026-09-21_to_2026-12-21"', '"resources/data/crypto"')
    if ($moved -ne $text) { [IO.File]::WriteAllText($panel, $moved) }
    Write-Output "Kept the existing $panel"
} else {
    $text = [IO.File]::ReadAllText((Join-Path (Split-Path -Parent (Split-Path -Parent $desktop)) 'backtest.toml'))
    $packaged = $text.Replace('"data/crypto"', '"resources/data/crypto"')
    if ($packaged -eq $text) { throw 'backtest.toml no longer names the bundled dataset' }
    [IO.File]::WriteAllText($panel, $packaged)
}
Write-Output (Join-Path $release 'Backtest Engine.exe')
