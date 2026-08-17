$ErrorActionPreference = "Stop"
Set-Location -LiteralPath $PSScriptRoot
if (-not (python -c "import duckdb" 2>$null)) {
    python -m pip install -e .
}
python -m apogee demo
