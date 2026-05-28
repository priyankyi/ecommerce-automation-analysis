$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$repoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$venvPath = Join-Path $repoRoot '.venv'
$activatePath = Join-Path $venvPath 'Scripts\Activate.ps1'

try {
    Push-Location $repoRoot
    try {
        if (Test-Path -LiteralPath $activatePath) {
            . $activatePath
            Write-Host 'Activated local .venv.' -ForegroundColor DarkCyan
        }
        else {
            Write-Host 'No .venv found, using current Python environment.' -ForegroundColor Yellow
        }

        Write-Host 'Running isolated Flipkart API capability audit...' -ForegroundColor Cyan
        & python -m src.integrations.flipkart_seller_api.test_flipkart_api_capabilities --date-from 2026-05-01 --date-to 2026-05-02 --max-results 5
        if ($LASTEXITCODE -ne 0) {
            throw "Capability audit failed with exit code $LASTEXITCODE."
        }
        Write-Host 'Capability audit completed successfully.' -ForegroundColor Green
    }
    finally {
        Pop-Location
    }
}
catch {
    Write-Host "Capability audit failed: $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
