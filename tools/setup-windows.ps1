param([switch]$CheckOnly, [switch]$FindInno, [switch]$FindDotNet)

$ErrorActionPreference = 'Stop'

function Find-InnoCompiler {
    # ISCC prints its major version in the banner and usage details on stderr.
    $ErrorActionPreference = 'Continue'
    $paths = @(
        (Get-Command ISCC.exe -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1 -ExpandProperty Source)
    )
    foreach ($key in @(
        'HKCU:\Software', 'HKLM:\Software', 'HKLM:\Software\WOW6432Node'
    )) {
        $location = (Get-ItemProperty "$key\Microsoft\Windows\CurrentVersion\Uninstall\Inno Setup 6_is1" -ErrorAction SilentlyContinue).InstallLocation
        if ($location) { $paths += Join-Path $location 'ISCC.exe' }
    }
    foreach ($dir in @(${env:ProgramFiles(x86)}, $env:ProgramFiles, "$env:LOCALAPPDATA\Programs")) {
        if ($dir) { $paths += Join-Path $dir 'Inno Setup 6\ISCC.exe' }
    }
    foreach ($path in $paths) {
        if ($path -and (Test-Path -LiteralPath $path -PathType Leaf)) {
            $banner = & $path '/?' 2>$null
            if ($banner -match '^Inno Setup 6\b') { return $path }
        }
    }
}

function Find-DotNetSdk {
    $paths = @(Get-Command dotnet.exe -All -CommandType Application -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source)
    foreach ($dir in @($env:DOTNET_ROOT, "$env:ProgramW6432\dotnet", "$env:ProgramFiles\dotnet", "$env:LOCALAPPDATA\Microsoft\dotnet", "$env:USERPROFILE\.dotnet")) {
        if ($dir -and [IO.Path]::IsPathRooted($dir)) { $paths += Join-Path $dir 'dotnet.exe' }
    }
    foreach ($path in ($paths | Select-Object -Unique)) {
        if (Test-Path -LiteralPath $path -PathType Leaf) {
            $sdks = & $path --list-sdks
            if ($LASTEXITCODE -eq 0 -and ($sdks -match '^10\.\d+\.\d+\s')) { return $path }
        }
    }
}

if ($FindDotNet) {
    $sdk = Find-DotNetSdk
    if (!$sdk) { exit 1 }
    $sdk
    exit 0
}

if ($FindInno) {
    $compiler = Find-InnoCompiler
    if (!$compiler) { exit 1 }
    $compiler
    exit 0
}

$packages = [ordered]@{
    'Microsoft.DotNet.SDK.10' = @{ Name = '.NET 10 SDK'; Check = { Find-DotNetSdk } }
    'JRSoftware.InnoSetup' = @{ Name = 'Inno Setup 6'; Check = { Find-InnoCompiler } }
}

$missing = foreach ($id in $packages.Keys) {
    $package = $packages[$id]
    $found = & $package.Check
    if ($found) {
        Write-Host "[OK] $($package.Name) - $found"
    } else {
        Write-Host "[Fehlt] $($package.Name)"
        $id
    }
}
if (!$missing) { Write-Host 'Windows-Buildumgebung bereit.'; exit 0 }
if ($CheckOnly) { exit 1 }
if (!(Get-Command winget.exe -CommandType Application -ErrorAction SilentlyContinue)) {
    Write-Host 'Bitte App-Installer im Microsoft Store installieren oder aktualisieren und dieses Tool erneut starten.'
    exit 1
}
foreach ($id in $missing) {
    Write-Host "Installiere $($packages[$id].Name) ..."
    & winget.exe install --exact --id $id --source winget --accept-source-agreements --accept-package-agreements
    if ($LASTEXITCODE -ne 0) {
        Write-Host "WinGet meldet Fehler $LASTEXITCODE bei $id. Nach der Behebung das Tool erneut starten."
        exit 1
    }
}
$env:Path = "$env:Path;$([Environment]::GetEnvironmentVariable('Path','Machine'));$([Environment]::GetEnvironmentVariable('Path','User'))"
foreach ($package in $packages.Values) {
    if (!(& $package.Check)) {
        Write-Host "$($package.Name) ist nach der Installation nicht auffindbar. Bitte ein neues Terminal oeffnen und setup-windows.cmd -CheckOnly ausfuehren."
        exit 1
    }
}
Write-Host 'Windows-Buildumgebung bereit. Den Build in einem neuen Fenster starten.'
