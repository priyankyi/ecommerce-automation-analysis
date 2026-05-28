$ErrorActionPreference = "Stop"

Write-Host "Starting isolated Flipkart API P&L Streamlit app..." -ForegroundColor Cyan
python -m streamlit run src/apps/flipkart_api_pnl_app.py
