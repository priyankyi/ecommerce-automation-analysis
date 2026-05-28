$ErrorActionPreference = "Stop"

$venvPython = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
if (Test-Path $venvPython) {
    & $venvPython -m src.integrations.flipkart_seller_api.export_missing_cogs
} else {
    python -m src.integrations.flipkart_seller_api.export_missing_cogs
}

Write-Host "Fill data/output/flipkart_api_pnl/api_missing_cogs_input_template.csv, then copy/save it as data/input/flipkart_api_pnl/manual_cogs.csv."
