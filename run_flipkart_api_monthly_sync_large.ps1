$ErrorActionPreference = "Stop"

Write-Host "Starting Flipkart API Monthly Sync large mode..."

$venvPython = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
if (Test-Path $venvPython) {
    & $venvPython -m src.integrations.flipkart_seller_api.run_monthly_sync --date-from 2026-05-01 --date-to 2026-05-31 --max-order-pages 50 --max-return-pages 100 --page-size 20 --max-join-lookups 500 --allow-large-sync
} else {
    python -m src.integrations.flipkart_seller_api.run_monthly_sync --date-from 2026-05-01 --date-to 2026-05-31 --max-order-pages 50 --max-return-pages 100 --page-size 20 --max-join-lookups 500 --allow-large-sync
}

Write-Host "Flipkart API Monthly Sync large mode completed."
