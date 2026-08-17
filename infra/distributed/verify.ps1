$ErrorActionPreference = "Stop"
$wslDistro = if ($env:APOGEE_WSL_DISTRO) { $env:APOGEE_WSL_DISTRO } else { "Ubuntu" }

& (Join-Path $PSScriptRoot "manage.ps1") up

function Test-WindowsDocker {
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = "SilentlyContinue"
    & docker info 2>$null | Out-Null
    $available = $LASTEXITCODE -eq 0
    $ErrorActionPreference = $previousPreference
    return $available
}

$useWindowsDocker = Test-WindowsDocker

function Invoke-Engine([string[]]$Arguments) {
    if ($useWindowsDocker) {
        & docker @Arguments
    } else {
        & wsl -d $wslDistro -u root -- docker @Arguments
    }
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed." }
}

$deadline = (Get-Date).AddMinutes(5)
do {
    Start-Sleep -Seconds 5
    $producerState = (Invoke-Engine @(
        "inspect", "apogee-distributed-request-producer-1",
        "--format", "{{.State.Status}} {{.State.ExitCode}}"
    ) | Out-String).Trim()
    if ($producerState -eq "exited 0") { break }
    if ($producerState -match "exited ([1-9])") { throw "Request producer failed: $producerState" }
} while ((Get-Date) -lt $deadline)

if ((Get-Date) -ge $deadline) { throw "Producer did not complete within five minutes." }

$counts = (Invoke-Engine @(
    "exec", "apogee-distributed-trino-1", "trino", "--output-format", "CSV",
    "--execute", "SELECT count(*), count(DISTINCT request_id) FROM iceberg.apogee.llm_requests"
) | Out-String).Trim()

if ($counts -notmatch '"18000","18000"') {
    throw "Iceberg idempotency assertion failed. Trino returned: $counts"
}

$overview = Invoke-RestMethod -Uri "http://localhost:8082/jobs/overview"
$runningJob = $overview.jobs | Where-Object { $_.state -eq "RUNNING" } | Select-Object -First 1
if (-not $runningJob) { throw "No running Flink job was found." }

$checkpoints = Invoke-RestMethod -Uri "http://localhost:8082/jobs/$($runningJob.jid)/checkpoints"
if ($checkpoints.counts.completed -lt 1) { throw "Flink has not completed a checkpoint." }

Invoke-Engine @(
    "exec", "apogee-distributed-trino-1", "trino", "--execute",
    "SELECT model_name, prompt_version, round(approx_percentile(latency_ms, 0.95), 1) AS p95_ms, round(avg(cost_usd), 6) AS cost_per_request, round(avg(groundedness_score), 3) AS groundedness FROM iceberg.apogee.llm_requests GROUP BY 1,2 ORDER BY 1,2"
)

Write-Output "Distributed profile verified: 18,000 unique Iceberg rows; $($checkpoints.counts.completed) completed Flink checkpoints."
