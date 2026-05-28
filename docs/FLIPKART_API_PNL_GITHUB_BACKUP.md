# Flipkart API P&L GitHub Backup

This is a separate logical app inside the existing local repository. It must stay isolated from the report-based Flipkart Control Tower.

Recommended strategy:

1. Create a branch: `flipkart-api-pnl-isolated`
2. Commit only isolated app/backend files.
3. Push to a separate private GitHub repo if full separation is desired.
4. Alternative: push this branch to the current private repo and deploy Streamlit from `src/apps/flipkart_api_pnl_app.py`.

Suggested new private repo name:

`sparkworld-flipkart-api-pnl-console`

Suggested Streamlit app name:

`sparkworld-flipkart-api-pnl.streamlit.app`

Rules:

- Do not push credentials.
- Do not push `credentials/flipkart_api.env`.
- Do not push SQLite cache files.
- Do not create a nested `.git` folder inside this repo without approval.
- Do not overwrite the current production repo, branch, or release flow.
- Rotate/revoke the exposed Flipkart API secret before using this app in production.
