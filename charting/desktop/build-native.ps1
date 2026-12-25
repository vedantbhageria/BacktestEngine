$ErrorActionPreference = 'Stop'
$desktop = $PSScriptRoot
$charting = Split-Path -Parent $desktop
$build = Join-Path $desktop '.build'
New-Item -ItemType Directory -Path $build,(Join-Path $build 'temp') -Force | Out-Null
$env:TEMP=Join-Path $build 'temp'
$env:TMP=$env:TEMP
$env:CARGO_HOME=Join-Path $build 'cargo-home'
$env:CARGO_TARGET_DIR=Join-Path $build 'rust-target'
$env:RUSTFLAGS='-C target-cpu=native'
$env:PATH=(Join-Path $env:USERPROFILE '.cargo\bin')+';'+$env:PATH
$programFilesX86=[Environment]::GetEnvironmentVariable('ProgramFiles(x86)')
$vswhere=Join-Path $programFilesX86 'Microsoft Visual Studio\Installer\vswhere.exe'
$vs=& $vswhere -latest -products '*' -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
if (!$vs) { throw 'Visual Studio C++ Build Tools are required' }
$vc=Join-Path $vs 'VC\Auxiliary\Build\vcvars64.bat'
$chartManifest=Join-Path $charting 'Cargo.toml'
$command='call "'+$vc+'" && cargo build --release --manifest-path "'+$chartManifest+'"'
cmd.exe /d /s /c $command
if ($LASTEXITCODE -ne 0) { throw 'Rust build failed' }
& (Join-Path $desktop 'package.ps1')
