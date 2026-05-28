$ErrorActionPreference = "Stop"

$manualCogsPath = Join-Path $PSScriptRoot "data\input\flipkart_api_pnl\manual_cogs.csv"
if (-not (Test-Path $manualCogsPath)) {
    Write-Host "Create data/input/flipkart_api_pnl/manual_cogs.csv using data/templates/flipkart_api_cogs_template.csv" -ForegroundColor Yellow
}

$venvPython = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
if (Test-Path $venvPython) {
    & $venvPython -m src.integrations.flipkart_seller_api.join_cogs --cogs-csv data/input/flipkart_api_pnl/manual_cogs.csv
} else {
    python -m src.integrations.flipkart_seller_api.join_cogs --cogs-csv data/input/flipkart_api_pnl/manual_cogs.csv
}
