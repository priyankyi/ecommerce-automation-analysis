# Flipkart API P&L MVP

The MVP creates a read-only Flipkart Seller API foundation separate from the current report-based dashboard.

Included:

- API health and capability audit
- Client credentials token generation with safe local secret loading
- Read-only returns probe
- Read-only shipment/order lookup probe
- Read-only listing probe
- Reports API access probe behind an explicit flag
- SQLite cache schema
- Separate Streamlit app entrypoint
- FSN/SKU return intelligence calculation from cached API rows
- Isolation verifier
- Optional Google Sheet export guard

Not included:

- Heavy full sync
- Write/action endpoints
- Inventory, price, listing, return, order, manifest, dispatch, or cancel changes
- Google Ads calls
- SerpApi or visual search calls
- Current dashboard or current Google Sheet changes

P&L rule:

API P&L ledger remains disabled until Reports API access is live-tested and confirmed.
