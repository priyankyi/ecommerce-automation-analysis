if (Test-Path ".venv\Scripts\Activate.ps1") {
    . .\.venv\Scripts\Activate.ps1
}

python -m src.integrations.flipkart_seller_api.build_order_denominator --date-from 2026-05-01 --date-to 2026-05-02 --lookback-days 60 --mode sku-targeted --max-skus 20 --max-pages 3 --page-size 20
python -m src.integrations.flipkart_seller_api.build_return_rates --date-from 2026-05-01 --date-to 2026-05-02
