$ErrorActionPreference = "Stop"

Write-Host "Starting Flipkart API Monthly Sync v1..."

$venvPython = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
if (Test-Path $venvPython) {
    & $venvPython -m src.integrations.flipkart_seller_api.run_monthly_sync --date-from 2026-05-01 --date-to 2026-05-31 --max-order-pages 25 --max-return-pages 25 --page-size 20
} else {
    python -m src.integrations.flipkart_seller_api.run_monthly_sync --date-from 2026-05-01 --date-to 2026-05-31 --max-order-pages 25 --max-return-pages 25 --page-size 20
}

Write-Host "Flipkart API Monthly Sync v1 completed."
