# Flipkart API P&L SOP

1. Rotate the exposed Flipkart API secret first.
2. Create `credentials/flipkart_api.env` locally from `credentials/flipkart_api.env.example`.
3. Load those env vars in the PowerShell session.
4. Run capability audit:

```powershell
python -m src.integrations.flipkart_seller_api.test_flipkart_api_capabilities --date-from 2026-05-01 --date-to 2026-05-02 --max-results 5
```

5. Test Reports API only when intentionally checking P&L access:

```powershell
python -m src.integrations.flipkart_seller_api.test_flipkart_api_capabilities --include-reports --date-from 2026-05-01 --date-to 2026-05-02 --max-results 5
```

6. Start the separate app:

```powershell
.\run_flipkart_api_pnl_app.ps1
```

Use rules:

- Use live lookup for one order item, order, shipment, SKU, or small return date range at a time.
- Use FSN/SKU return intelligence only after the cache has enough order and return rows for the period.
- P&L is allowed only after Reports API access works.
- Do not call write/action endpoints.
- Do not reuse the old `MASTER_SKU_DATABASE` spreadsheet ID.
- Do not paste credentials into chat, docs, commits, or screenshots.
