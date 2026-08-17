param(
    [ValidateSet("up", "status", "down")]
    [string]$Action = "up"
)

$ErrorActionPreference = "Stop"
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$composeFile = Join-Path $projectRoot "compose.distributed.yaml"
$wslDistro = if ($env:APOGEE_WSL_DISTRO) { $env:APOGEE_WSL_DISTRO } else { "Ubuntu" }

function Test-WindowsDocker {
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { return $false }
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = "SilentlyContinue"
    & docker info 2>$null | Out-Null
    $available = $LASTEXITCODE -eq 0
    $ErrorActionPreference = $previousPreference
    return $available
}

function Start-WslDocker {
    if (-not (Get-Command wsl -ErrorAction SilentlyContinue)) {
        throw "Neither Docker Desktop nor WSL is available."
    }

    & wsl -d $wslDistro -u root -- systemctl start docker
    if ($LASTEXITCODE -ne 0) { throw "Could not start Docker in WSL distro '$wslDistro'." }

    # A command-only WSL session may shut down after it returns, which stops
    # systemd services and containers. Keep one detached distro process alive.
    $pidFile = Join-Path $env:TEMP "apogee-wsl-keepalive.pid"
    $keepAlive = $null
    if (Test-Path $pidFile) {
        $existingPid = [int](Get-Content $pidFile -ErrorAction SilentlyContinue)
        $keepAlive = Get-Process -Id $existingPid -ErrorAction SilentlyContinue
    }
    if (-not $keepAlive) {
        $stdout = Join-Path $env:TEMP "apogee-wsl-keepalive.out"
        $stderr = Join-Path $env:TEMP "apogee-wsl-keepalive.err"
        $keepAlive = Start-Process -FilePath wsl.exe `
            -ArgumentList @("-d", $wslDistro, "-u", "root", "--exec", "sleep", "infinity") `
            -WindowStyle Hidden -PassThru `
            -RedirectStandardOutput $stdout -RedirectStandardError $stderr
        Set-Content -Path $pidFile -Value $keepAlive.Id
    }
}

$useWindowsDocker = Test-WindowsDocker
if (-not $useWindowsDocker) { Start-WslDocker }

function Invoke-Compose([string[]]$Arguments) {
    if ($useWindowsDocker) {
        & docker compose -f $composeFile @Arguments
    } else {
        $drive = $composeFile.Substring(0, 1).ToLowerInvariant()
        $pathWithoutDrive = $composeFile.Substring(2).Replace("\", "/")
        $wslComposeFile = "/mnt/$drive$pathWithoutDrive"
        & wsl -d $wslDistro -u root -- docker compose -f $wslComposeFile @Arguments
    }
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose action failed." }
}

switch ($Action) {
    "up" {
        Invoke-Compose @("up", "-d", "--build")
        Invoke-Compose @("ps")
    }
    "status" { Invoke-Compose @("ps") }
    "down" { Invoke-Compose @("down") }
}

Write-Output "Docker engine: $(if ($useWindowsDocker) { 'Docker Desktop' } else { "WSL/$wslDistro" })"
