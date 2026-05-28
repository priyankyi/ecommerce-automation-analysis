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

        Write-Host 'Running safe Flipkart token diagnostics...' -ForegroundColor Cyan
        & python -m src.integrations.flipkart_seller_api.token_diagnostics
        if ($LASTEXITCODE -ne 0) {
            throw "Token diagnostic failed with exit code $LASTEXITCODE."
        }
        Write-Host 'Token diagnostics completed successfully.' -ForegroundColor Green
    }
    finally {
        Pop-Location
    }
}
catch {
    Write-Host "Token diagnostics failed: $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
