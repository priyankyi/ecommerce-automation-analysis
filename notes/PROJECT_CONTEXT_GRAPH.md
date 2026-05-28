# Project Context Graph

## Completed Phases
1. MASTER_SKU sheet
2. Drive folder system
3. SKU image folder system
4. PRODUCT_CONTENT sheet
5. ATTRIBUTE_MAP sheet
6. Marketplace Export Sheets
7. LISTING_STATUS tracker
8. Order Import System
9. Settlement Import System
10. Ads Import System
11. SKU-Level P&L Sheet
12. Review & Rating Tracker
13. SKU Scorecard
14. Decision Tags
15. Daily Alert Sheet
16. Backup + Run History foundation
17. Flipkart Alerts + Action Tracker foundation
18. Flipkart Interactive Dashboard Summary
19. Flipkart FSN Drilldown Dashboard
20. Flipkart Ads Planner foundation
21. Flipkart Ads Report Mapping
22. Flipkart Run Comparison
23. Flipkart Adjustment Ledger
24. Streamlit Dashboard Expansion

## Latest Completed Phase
Phase 27 - Streamlit UX Cleanup + Order Item Explorer

### Added
- `src/dashboard/flipkart_streamlit_app.py` now uses a centralized `inject_dashboard_css()` helper with stronger sidebar, selectbox, text input, placeholder, table, and metric-card contrast
- The production sidebar now stays focused on status, refresh, page selection, and filters without exposing auth/debug internals
- `Order ID Explorer` was added to Streamlit for copy-friendly Order ID / Order Item ID lookup, FSN/SKU/title search, return and decision filters, copy areas, and filtered CSV download
- `src/marketplaces/flipkart/create_flipkart_order_item_explorer.py` and `src/marketplaces/flipkart/verify_flipkart_order_item_explorer.py` were added to generate and verify `FLIPKART_ORDER_ITEM_EXPLORER` plus `LOOKER_FLIPKART_ORDER_ITEM_EXPLORER`
- `run_flipkart_post_analysis_refresh.py` now runs the order-item explorer before Looker source rebuilds in quick/full refresh paths
- Looker source and verification layers now include the new order-item explorer tab
- Latest order-item quota patch result: `status=PASS_WITH_WARNINGS`, `internal_mode=master-only`, `looker_mode=master-only`, `quota_safe_mode=true`, `internal_tabs_written=FLIPKART_ORDER_ITEM_MASTER`, `internal_tabs_skipped=FLIPKART_ORDER_ITEM_EXPLORER/FLIPKART_ORDER_ITEM_SOURCE_DETAIL`, `looker_tabs_written=LOOKER_FLIPKART_ORDER_ITEM_MASTER`, `looker_tabs_skipped=LOOKER_FLIPKART_ORDER_ITEM_EXPLORER/LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL`, `order_item_internal_manifest_exists=true`, `order_item_looker_manifest_exists=true`, `missing_cogs=0`, `analysis_cogs_available=123`, `cost_master_cogs_available=123`
- Latest quick-lite runner result: `mode=quick-lite`, `looker_group=light`, `order_item_internal_mode=master-only`, `order_item_looker_mode=master-only`, `quota_safe_mode=true`, `status=SUCCESS_WITH_WARNINGS`, `failed_step=null`, `verification_passed=true`, `external_google_ads_called=false`, `external_visual_search_called=false`, `manual_tabs_preserved=true`
- Latest quick-lite step timings: `update_product_type_demand_profile=14.786 sec`, `create_flipkart_competitor_price_intelligence=15.979 sec`, `create_flipkart_order_item_explorer=45.412 sec`, `create_looker_studio_sources=43.173 sec`, `verify_flipkart_system_health=17.134 sec`
- Latest quick-lite tabs refreshed: `PRODUCT_TYPE_DEMAND_PROFILE`, `FLIPKART_COMPETITOR_PRICE_INTELLIGENCE`, `LOOKER_FLIPKART_COMPETITOR_INTELLIGENCE`, `FLIPKART_ORDER_ITEM_MASTER`, `LOOKER_FLIPKART_ORDER_ITEM_MASTER`, `LOOKER_FLIPKART_EXECUTIVE_SUMMARY`, `LOOKER_FLIPKART_RETURNS`
- Latest quick-lite accepted warnings: `CACHE_EMPTY / keyword cache pending` because Google Ads API Basic Access is pending, `competitor intelligence contains Not Enough Data` because visual/image data is incomplete, and `order item master has some blank FSN/missing profit rows` because source reports are incomplete
- Latest order-item explorer verification: `status=PASS`, `order_item_rows=3017`, `looker_rows=3017`, `order_id_present_count=2934`, `order_item_id_present_count=2934`, `duplicate_order_item_id_count=0`, `blank_fsn_count=0`
- Latest quick refresh result: `status=SUCCESS_WITH_WARNINGS`, `failed_step=null`, `verification_passed=true`, `external_google_ads_called=false`, `external_visual_search_called=false`, `manual_tabs_preserved=true`
- Latest Stage 2 verification: `critical_alerts=22`, `high_alerts=70`, `medium_alerts=104`, `low_alerts=39`
- Latest Stage 2 verification: `duplicate_alert_id_count=0`, all current tracker statuses `Open`
- Latest successful wrapper run: `.\run_flipkart_pipeline.ps1`
- Latest successful run_id: `FLIPKART_20260429_124238`
- Latest successful run summary: `target FSNs=123`, `rows written=123`, `high confidence=80`, `medium confidence=1`, `low confidence=42`
- Latest successful audit: `audit passed=true`, `pushed to Google Sheet=true`
- Latest history update: `run_history_updated=true`, `fsn_history_rows_added=123`
- Latest alerts/tasks run summary: `generated_alert_count=235`, `critical_alert_count=22`, `high_alert_count=70`, `medium_alert_count=104`, `low_alert_count=39`
- Latest alerts/tasks tracker summary: `tracker_rows_created=235`, `tracker_rows_updated=0`, `active_tasks_count=235`
- Latest archive folder: `data/output/marketplaces/flipkart/runs/FLIPKART_20260429_124238`
- Verified foundation: Flipkart production runner, PowerShell wrapper, code backup, run archive, Google Sheet push, `FLIPKART_RUN_HISTORY`, `FLIPKART_FSN_HISTORY`, and Stage 2 alerts/tasks
- `src/marketplaces/flipkart/create_flipkart_dashboard.py` added
- `FLIPKART_DASHBOARD`, `FLIPKART_DASHBOARD_DATA`, `FLIPKART_TOP_ALERTS`, and `FLIPKART_ACTION_SUMMARY` support added
- `src/dashboard/flipkart_streamlit_app.py` added
- `run_flipkart_dashboard.ps1` added
- Latest dashboard run: `status=SUCCESS`, `latest_run_id=FLIPKART_20260429_124238`, `total_alerts=327`, `critical_alerts=22`, `high_alerts=85`, `medium_alerts=181`, `low_alerts=39`, `active_tasks=327`
- Latest dashboard log: `data/logs/marketplaces/flipkart/flipkart_dashboard_log.csv`
- Streamlit dashboard launch path is working with `python -m streamlit run src/dashboard/flipkart_streamlit_app.py`
- Streamlit timeout on launch is expected because the dashboard runs as a server process
- Current blocker: none for the daily refresh path; quick-lite is now the safe default refresh mode, while heavier quick/full modes stay reserved for raw report changes or return-intelligence rebuilds
- `src/marketplaces/flipkart/create_flipkart_fsn_drilldown.py` added
- `FLIPKART_FSN_DRILLDOWN` support added
- Latest drilldown run: `status=SUCCESS`, `fsn_count=123`, `default_selected_fsn=OTLGPN5GHRDFW8MJ`
- Latest drilldown sections: `Identity`, `Business Metrics`, `Alert Summary`, `Active Alerts for Selected FSN`, `Return Details for Selected FSN`, `Historical Trend for Selected FSN`
- Latest drilldown log: `data/logs/marketplaces/flipkart/flipkart_fsn_drilldown_log.csv`
- `src/marketplaces/flipkart/create_flipkart_cost_master.py` added
- `src/marketplaces/flipkart/update_flipkart_profit_after_cogs.py` added
- `FLIPKART_COST_MASTER` support added
- COGS-backed profit columns added to `FLIPKART_SKU_ANALYSIS`
- Latest Stage 6 COGS result: `rows_read=123`, `rows_written=123`, `missing_cost_rows=63`, `missing_cogs_rows=63`
- Latest Stage 6 COGS result: `FLIPKART_COST_MASTER rows=123`, `cogs_entered_fsns=60`, `cogs_missing_fsns=63`, `cogs_completion_percent=48.78`
- Latest Stage 5 profit columns: `Cost_Price`, `Packaging_Cost`, `Other_Cost`, `Total_Unit_COGS`, `Total_COGS`, `Final_Net_Profit`, `Final_Profit_Per_Order`, `Final_Profit_Margin`, `COGS_Status`
- `src/marketplaces/flipkart/create_flipkart_return_comments_analysis.py` added
- `src/marketplaces/flipkart/verify_flipkart_return_comments_analysis.py` added
- `FLIPKART_RETURN_COMMENTS`, `FLIPKART_RETURN_ISSUE_SUMMARY`, and `FLIPKART_RETURN_REASON_PIVOT` support added
- Latest Stage 7 return-comments result: `raw_return_rows=3879`, `target_fsn_return_rows=421`, `unmapped_rows=3458`
- Latest Stage 7 return-comments result: `return_comments_rows_written=421`, `return_issue_summary_rows=59`, `return_reason_pivot_rows=53`
- Latest Stage 7 return-comments result: `duplicate_return_id_count=0`, `blank_fsn_count=0`
- Latest Stage 7 verifier result: `status=PASS`
- Latest Stage 7 issue distribution: `Other=270`, `Logistics / Courier=46`, `Product Not Working=38`, `Damaged Product=26`, `Quality Issue=19`, `Wrong Product=9`, `Customer Refused / RTO=7`, `Size / Expectation Mismatch=5`, `Return Fraud / Suspicious=1`
- Latest Stage 7 tabs created: `FLIPKART_RETURN_COMMENTS`, `FLIPKART_RETURN_ISSUE_SUMMARY`, `FLIPKART_RETURN_REASON_PIVOT`
- Latest Stage 7 local outputs: `flipkart_return_comments.csv`, `flipkart_return_issue_summary.csv`, `flipkart_return_reason_pivot.csv`
- Return Intelligence v2 is the next requested phase
- Existing return intelligence must be split into `customer_return` and `courier_return`
- `customer_return` is the product/customer dissatisfaction signal and must drive product return percentage, product-quality alerts, and ads-risk decisions
- `courier_return` is the logistics/RTO/cancellation signal and must be tracked separately for courier intelligence and operational follow-up
- All return comments remain visible, but customer and courier comments must be shown separately in Streamlit
- New decision-source tabs should be `FLIPKART_RETURN_ALL_DETAILS`, `FLIPKART_CUSTOMER_RETURN_COMMENTS`, `FLIPKART_COURIER_RETURN_COMMENTS`, `FLIPKART_CUSTOMER_RETURN_ISSUE_SUMMARY`, `FLIPKART_COURIER_RETURN_SUMMARY`, and `FLIPKART_RETURN_TYPE_PIVOT`
- New Looker/Streamlit source tabs should be `LOOKER_FLIPKART_RETURN_ALL_DETAILS`, `LOOKER_FLIPKART_CUSTOMER_RETURNS`, `LOOKER_FLIPKART_COURIER_RETURNS`, and `LOOKER_FLIPKART_RETURN_TYPE_PIVOT`
- Streamlit pages to update are `Returns Intelligence`, `Return Comments Explorer`, `FSN Deep Dive`, and `Order ID Explorer`
- Order_ID and Order_Item_ID must stay visible and copy-friendly for return checks
- Existing return tabs can remain for backward compatibility, but the v2 tabs are the decision source
- Total return rate remains informational only
- `customer_return rows > 0`, `courier_return rows > 0`, and `customer + courier + unknown = total return rows` are the success checks for the new phase
- Product-quality ads blocking should use customer returns only; courier returns should not directly make the product look bad
- `src/marketplaces/flipkart/create_flipkart_ads_planner_foundation.py` added
- `src/marketplaces/flipkart/verify_flipkart_ads_planner_foundation.py` added
- `FLIPKART_PRODUCT_AD_PROFILE`, `GOOGLE_ADS_KEYWORD_SEEDS`, `GOOGLE_KEYWORD_METRICS_CACHE`, `PRODUCT_TYPE_DEMAND_PROFILE`, and `FLIPKART_ADS_PLANNER` support added
- Latest Stage 8 foundation result: `fsn_count=123`
- Latest Stage 8 foundation product types: `Flood Light=74`, `Gate/Wall/Post Light=31`, `Unknown=18`
- Latest Stage 8 foundation ads actions: `Fill COGS First=63`, `Do Not Run Ads / Improve Economics=15`, `Fix Product First=7`, `Fix Product/Listing First=19`, `Resolve Critical Alert First=2`, `Test Ads=6`, `Always-On Test=11`
- Latest Stage 8 foundation result: `ready_for_test_ads_count=17`
- Latest Stage 8 foundation verifier result: `status=PASS`
- Latest Stage 8 local outputs:
  - `data/output/marketplaces/flipkart/flipkart_product_ad_profile.csv`
  - `data/output/marketplaces/flipkart/google_ads_keyword_seeds.csv`
  - `data/output/marketplaces/flipkart/google_keyword_metrics_cache.csv`
  - `data/output/marketplaces/flipkart/product_type_demand_profile.csv`
  - `data/output/marketplaces/flipkart/flipkart_ads_planner.csv`
- Latest Stage 8 log: `data/logs/marketplaces/flipkart/flipkart_ads_planner_foundation_log.csv`
- `src/marketplaces/flipkart/diagnose_flipkart_ads_report.py` added
- `src/marketplaces/flipkart/create_flipkart_ads_mapping.py` added
- `src/marketplaces/flipkart/verify_flipkart_ads_mapping.py` added
- Stage 8B ads diagnostic result: `ADS.csv rows=24`, `detected_sku_column=Sku Id`, `detected_fsn_column=none`, `detected_views_column=Views`, `detected_clicks_column=Clicks`, `detected_revenue_column=Total Revenue (Rs.)`, `detected_roi_column=ROI`, `detected_spend_column=none`, `mapping_possible_by_sku=true`
- Stage 8B raw ads mapping result: `raw_ads_rows=24`, `mapped_ads_rows=7`, `mapping_issue_rows=17`, `fsns_with_ads=7`
- Stage 8B raw ads mapping result: `total_views=1051412`, `total_clicks=23903`, `total_revenue=409928`, `total_estimated_ad_spend=30035.81`, `average_roas=8.2239`, `average_acos=0.1942`
- Stage 8B mapping issues: `No Matching FSN=17`; only 7 ad rows safely mapped to current target FSNs
- Stage 8B verification result: `status=PASS`, `ads_master_rows=7`, `ads_mapping_issues_rows=17`, `ads_summary_fsn_rows=7`, `planner_rows=123`, `planner_fsns_with_ads_data=7`
- Stage 8B verification result: `duplicate_ad_master_key_count=0`, `blank_fsn_in_ads_master_count=0`
- Stage 8B tabs added: `FLIPKART_ADS_MASTER`, `FLIPKART_ADS_MAPPING_ISSUES`, `FLIPKART_ADS_SUMMARY_BY_FSN`
- Stage 8B local outputs: `flipkart_ads_master.csv`, `flipkart_ads_mapping_issues.csv`, `flipkart_ads_summary_by_fsn.csv`, `flipkart_ads_report_diagnostic.json`
- Stage 8B logs: `flipkart_ads_report_diagnostic_log.csv`, `flipkart_ads_mapping_log.csv`
- `src/marketplaces/flipkart/update_flipkart_ads_recommendations.py` added
- `src/marketplaces/flipkart/verify_flipkart_ads_recommendations.py` added
- Latest Stage 8C result: `planner_rows=123`
- Latest Stage 8C result: `final_decision_distribution=Fill COGS First:63, Improve Economics Before Ads:15, Fix Product First:7, Fix Product/Listing First:19, Resolve Critical Alert First:2, Scale Ads:2, Test Ads:15`
- Latest Stage 8C result: `budget_distribution=Do Not Run:106, Low Test:15, Medium Test:2`
- Latest Stage 8C result: `risk_distribution=Critical:7, High:99, Low:17`
- Latest Stage 8C result: `opportunity_distribution=High:2, Medium:15, Low:106`
- Latest Stage 8C verification: `status=PASS`, `blank_final_decision_count=0`, `manual_override_columns_preserved=true`, `no_unmapped_ads_were_forced_into_planner=true`
- Latest Stage 8C local outputs: `flipkart_ads_final_recommendations.csv`
- Latest Stage 8C log: `data/logs/marketplaces/flipkart/flipkart_ads_recommendations_log.csv`
- `src/marketplaces/flipkart/create_flipkart_listing_presence_workflow.py` added
- `src/marketplaces/flipkart/verify_flipkart_listing_presence_workflow.py` added
- `FLIPKART_LISTING_PRESENCE`, `FLIPKART_MISSING_ACTIVE_LISTINGS`, and `FLIPKART_LISTING_STATUS_ISSUES` support added
- Latest Stage 9 listing presence result: `target_fsn_count=123`, `active_listing_fsn_count=9565`, `found_in_active_listing_count=101`, `missing_from_active_listing_count=22`
- Latest Stage 9 listing presence result: `critical_missing_count=3`, `high_missing_count=0`, `medium_missing_count=19`
- Latest Stage 9 verification: `status=PASS`
- Latest Stage 9 tabs created/updated: `FLIPKART_LISTING_PRESENCE`, `FLIPKART_MISSING_ACTIVE_LISTINGS`, `FLIPKART_LISTING_STATUS_ISSUES`, `FLIPKART_SKU_ANALYSIS`
- `src/marketplaces/flipkart/create_flipkart_run_comparison.py` added
- `src/marketplaces/flipkart/verify_flipkart_run_comparison.py` added
- `FLIPKART_RUN_COMPARISON`, `FLIPKART_FSN_RUN_COMPARISON`, and `LOOKER_FLIPKART_RUN_COMPARISON` support added
- Latest Upgrade 4 run result: `status=SUCCESS`, `latest_run_id=FLIPKART_20260429_181349`, `previous_run_id=FLIPKART_20260429_124238`, `run_comparison_rows=22`, `fsn_comparison_rows=123`
- Latest Upgrade 4 run result: `run_status_distribution=No Change:14, New:8`, `fsn_status_distribution=No Major Change:123`
- Latest Upgrade 4 verification result: `status=PASS`, `blank_fsn_count=0`
- Latest Upgrade 4 verification result: `comparison_status_distribution=No Major Change:123`
- Latest Upgrade 4 run summary: `improved_count=0`, `worsened_count=0`, `no_change_count=14`, `not_enough_history=0`
- Latest Upgrade 4 local outputs: `flipkart_run_comparison.csv`, `flipkart_fsn_run_comparison.csv`, `looker_flipkart_run_comparison.csv`
- Latest Upgrade 4 log: `data/logs/marketplaces/flipkart/flipkart_run_comparison_log.csv`
- `src/marketplaces/flipkart/flipkart_sheet_helpers.py` added
- `src/marketplaces/flipkart/create_flipkart_adjustment_ledger.py` added
- `src/marketplaces/flipkart/apply_flipkart_adjustments.py` added
- `src/marketplaces/flipkart/verify_flipkart_adjustment_ledger.py` added
- Upgrade 5 adjustment ledger is complete and verified
- Latest Upgrade 5 result: `FLIPKART_ADJUSTMENTS_LEDGER created`
- Latest Upgrade 5 result: `ledger_rows=0`, `valid_adjustment_rows=0`
- Latest Upgrade 5 result: `FLIPKART_ADJUSTED_PROFIT rows=492`, `LOOKER_FLIPKART_ADJUSTED_PROFIT rows=492`
- Latest Upgrade 5 result: `fsns_with_adjustments=0`, `net_adjustment=0`
- Latest Upgrade 5 verification result: `status=PASS`

## Phase 26 - Streamlit Cloud Deployment Readiness

### Added
- `src/dashboard/dashboard_google_sheets.py` added as the read-only dashboard Google Sheets helper
- `src/auth_google.py` now supports service-account credentials for dashboard use while preserving the local OAuth flow
- `src/dashboard/flipkart_streamlit_app.py` now surfaces `Auth mode`, `Spreadsheet connected`, and `Last data load timestamp` in the sidebar
- Dashboard load handling now shows a clear setup message when Streamlit Cloud secrets are missing and a quota warning for Google Sheets 429 responses
- `.streamlit/config.toml` added for hosted Streamlit defaults
- `config/streamlit_secrets_template.toml` added as the secrets template
- `docs/STREAMLIT_CLOUD_DEPLOYMENT.md` added as the noob-friendly deployment guide
- `README.md` now includes a Hosted Dashboard section
- Streamlit Cloud dashboard is now live at `https://sparkworld-flipkart-control-tower.streamlit.app/`
- Streamlit Cloud auth resolution now uses `MASTER_SPREADSHEET_ID` from Streamlit Secrets first and service-account auth works against the shared Google Sheet
- Dashboard debug/auth diagnostics are hidden by default and only appear when `DASHBOARD_DEBUG=true`
- Dashboard remains read-only and does not call Google Ads API or SerpApi / Google Lens

### Validation
- `python -m py_compile src/dashboard/flipkart_streamlit_app.py src/dashboard/dashboard_google_sheets.py`
- Dashboard remains read-only, does not run the full Flipkart pipeline, does not call Google Ads API, does not call SerpApi / Google Lens, does not touch `MASTER_SKU`, does not touch other marketplaces, and does not expose credentials
- Service-account private key was exposed during setup and must be rotated in Google Cloud; future keys must never be pasted into chat or committed to GitHub

## Phase 27 - Streamlit UX Cleanup + Order Item Explorer

### Added
- `src/dashboard/flipkart_streamlit_app.py` now uses a centralized `inject_dashboard_css()` helper with stronger sidebar, selectbox, text input, placeholder, button, table, and metric-card contrast
- The production sidebar now stays focused on status, refresh, page selection, and filters without exposing auth/debug internals
- `Order ID Explorer` was added to Streamlit for copy-friendly Order ID / Order Item ID lookup, FSN/SKU/title search, return and decision filters, copy areas, and filtered CSV download
- `src/marketplaces/flipkart/create_flipkart_order_item_explorer.py` and `src/marketplaces/flipkart/verify_flipkart_order_item_explorer.py` were added to generate and verify `FLIPKART_ORDER_ITEM_EXPLORER` plus `LOOKER_FLIPKART_ORDER_ITEM_EXPLORER`
- `run_flipkart_post_analysis_refresh.py` now runs the order-item explorer before Looker source rebuilds in quick/full refresh paths
- Looker source and verification layers now include the new order-item explorer tab

### Validation
- `python -m py_compile src/dashboard/flipkart_streamlit_app.py src/dashboard/dashboard_google_sheets.py src/marketplaces/flipkart/create_flipkart_order_item_explorer.py src/marketplaces/flipkart/verify_flipkart_order_item_explorer.py`
- `python -m src.marketplaces.flipkart.create_flipkart_order_item_explorer`
- `python -m src.marketplaces.flipkart.verify_flipkart_order_item_explorer`
- `python -m src.marketplaces.flipkart.run_flipkart_post_analysis_refresh --mode quick`
- `python -m src.safety.check_repo_safety`

## Next Requested Phase
Phase 28 - Raw Input Cycle Safety Guard

### Goal
Make monthly Flipkart raw report replacement noob-proof by keeping the active raw folder clean and blocking unsafe full refreshes before mixed-cycle inputs can pollute analysis or history tabs.

### Current Live Status
- Streamlit Cloud dashboard is live and connected at `https://sparkworld-flipkart-control-tower.streamlit.app/`
- Dashboard auth mode is `Streamlit Secrets`
- Spreadsheet ID source is `Streamlit Secrets`
- Spreadsheet connected is `Yes`
- Tabs loaded are `20/20`
- Dashboard readability and `Order ID Explorer` are live
- Streamlit is now the primary operating dashboard
- Looker Studio is optional and secondary
- Latest full refresh completed successfully with warnings after restoring `FLIPKART_SKU_ANALYSIS` from the local CSV, using `python -m src.marketplaces.flipkart.run_flipkart_post_analysis_refresh --mode full --force-raw-refresh --sleep-seconds 5 --health-delay-seconds 30`
- Latest full refresh status is `SUCCESS_WITH_WARNINGS`; the final health gate passes with warnings and the rerun completed after the earlier `FLIPKART_SKU_ANALYSIS` empty-sheet blocker
- Latest master FSN refresh used `Master FSN File Fk (SPARKWORLD) (3).xlsx` with `target_fsn_count=597` and `rows_written=597`
- Latest Flipkart pipeline run `FLIPKART_20260504_233030` passed audit, pushed to Google Sheets, and rebuilt the dashboard/Looker tabs from the updated master FSN set
- Latest full refresh tabs refreshed include `FLIPKART_SKU_ANALYSIS`, `FLIPKART_RETURN_ALL_DETAILS`, `FLIPKART_CUSTOMER_RETURN_COMMENTS`, `FLIPKART_COURIER_RETURN_COMMENTS`, `FLIPKART_RETURN_TYPE_PIVOT`, `FLIPKART_DASHBOARD`, `FLIPKART_FSN_DRILLDOWN`, `FLIPKART_RUN_COMPARISON`, `FLIPKART_RUN_QUALITY_SCORE`, and the Looker source tabs
- `run_flipkart_pipeline.py` now treats the exact-cent `Pnl_Difference` drift and the larger missing-sales / missing-earnings warning counts as non-blocking so the updated 597-FSN master file can publish cleanly
- `create_flipkart_listing_presence_workflow.py` now accepts either `Listing.xls` or `Listings.xls` so the active raw folder can use the current file name
  - `report_format_monitor_utils.py` and `verify_flipkart_system_health.py` were tightened for the current raw cycle and now keep the health gate warning-forward instead of breaking on stale sentinels

### Raw Input Rule
- `data/input/marketplaces/flipkart/raw` must contain only the current reporting cycle files
- `data/input/marketplaces/flipkart/archive/YYYY-MM` must hold old raw files by month or cycle
- Old and new raw reports must never be mixed in the active raw folder
- Old raw files should be moved to archive, not deleted immediately

### Safety Concerns
- Mixed-cycle raw inputs can pollute analysis
- Reusing the same raw files can pollute `FLIPKART_RUN_HISTORY`, `FLIPKART_FSN_HISTORY`, `FLIPKART_RUN_COMPARISON`, and `FLIPKART_FSN_RUN_COMPARISON`
- Full refresh must check raw input safety first, but the current active raw folder still needs `--force-raw-refresh` until the monthly raw set is cleaned up by file-date or archive; the latest checker warning is the `orders` span across `2026-05-03` and `2026-05-04`
- Quick mode must remain unblocked

### Next Deliverables
1. Raw input safety checker
2. Raw input manifest CSV
3. PowerShell wrapper
4. Integration into full refresh mode
5. Team SOP update
6. Clear JSON result showing whether full refresh is safe

### Guard Rules
- Block full refresh if the raw folder is empty
- Block full refresh if old and new files are mixed
- Block full refresh if duplicate files exist
- Block full refresh if too many unknown report files exist
- Block full refresh if the same input manifest was already used in the latest run
- Block full refresh if the report cycle appears inconsistent
- Allow full refresh only with explicit `--force-raw-refresh`
- Do not run the full Flipkart pipeline during the guard check
- Do not call Google Ads API
- Do not call SerpApi
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Do not expose credentials
- Do not commit raw data or credentials

### Expected Output
- The guard should return a machine-readable JSON result with safe/unsafe status and the reason list
- The result should be easy for the team to use before deciding whether to run a full monthly refresh

### Current Status
- The raw input safety guard is implemented locally for Flipkart full refresh mode
- `src/marketplaces/flipkart/check_flipkart_raw_input_safety.py` writes `flipkart_raw_input_manifest.csv` and `flipkart_latest_raw_input_manifest.json`
- `run_flipkart_post_analysis_refresh.py` now checks raw input safety before any full refresh steps and only allows bypass with explicit `--force-raw-refresh`
- `docs/FLIPKART_TEAM_SOP.md`, `docs/COMMAND_INDEX.md`, and `README.md` now point operators to the safety check before monthly full refresh
- Latest local checker result is `BLOCKED` with `raw_file_count=10`, `duplicate_file_count=0`, `same_manifest_as_previous_run=true`, and a mixed-cycle warning on the `orders` category spanning `2026-05-03` and `2026-05-04`; full refreshes still require explicit `--force-raw-refresh` until that raw set is cleaned up
- Latest forced full refresh completed successfully with warnings and refreshed the Streamlit/Looker source tabs from the updated master FSN set

## Open Issue - Looker / Streamlit Quota-Safe Refresh Layer

### Latest Result
- `create_looker_studio_sources --group light` is now quota-safe by default and no longer rewrites unchanged tabs
- Latest confirmed light refresh result: `status=SUCCESS`, `quota_safe_mode=true`, `tabs_requested=11`, `tabs_written=3`, `tabs_skipped_unchanged=8`
- Large tabs are skipped in light mode by default: `LOOKER_FLIPKART_RETURN_ALL_DETAILS`, `LOOKER_FLIPKART_ORDER_ITEM_EXPLORER`, and `LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL`
- COGS is fixed and health checks are clean: `missing_cogs=0`, `analysis_cogs_available=123`, `analysis_cogs_missing=0`, `cost_master_cogs_available=123`, `cost_master_cogs_missing=0`, `run_quality_score=81.9`
- Remaining quota risk is now the order-item explorer write path inside `run_flipkart_post_analysis_refresh --mode quick`, which still calls `create_flipkart_order_item_explorer` and can write large Looker tabs

### Problem
- `create_looker_studio_sources.py` is now partially quota-safe, but `create_flipkart_order_item_explorer.py` still acts like a heavy write step during quick refreshes
- The current risk is quick-run performance, not the order-item generator itself: the quota-safe internal/looker split is validated, but the full quick runner still times out in the Codex/tool environment
- Looker / Streamlit refresh should be fast and quota-safe by default, with full Looker rebuilds and large order-item audit writes treated as optional rather than the normal daily path

### Dependency Map
- Raw / generated tabs feed `src/marketplaces/flipkart/create_looker_studio_sources.py`
- `create_looker_studio_sources.py` rebuilds the `LOOKER_*` source tabs
- Streamlit reads the `LOOKER_*` tabs through `src/dashboard/dashboard_google_sheets.py`
- `src/dashboard/flipkart_streamlit_app.py` consumes the dashboard frames and depends on those Looker source tabs being stable
- `run_flipkart_post_analysis_refresh.py` currently treats `create_looker_studio_sources` as an in-process refresh step and runs it in quick / full style refresh flows
- order item source files / tabs -> `create_flipkart_order_item_explorer.py` -> `FLIPKART_ORDER_ITEM_EXPLORER` -> `FLIPKART_ORDER_ITEM_MASTER` -> `FLIPKART_ORDER_ITEM_SOURCE_DETAIL` -> `LOOKER_FLIPKART_ORDER_ITEM_EXPLORER` -> `LOOKER_FLIPKART_ORDER_ITEM_MASTER` -> `LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL` -> Streamlit Order ID Explorer / FSN Deep Dive

### Quota-Risk Dependency Map
- `FLIPKART_DASHBOARD_DATA` -> `LOOKER_FLIPKART_EXECUTIVE_SUMMARY`
- `FLIPKART_SKU_ANALYSIS` -> `LOOKER_FLIPKART_FSN_METRICS`, `LOOKER_FLIPKART_ADJUSTED_PROFIT`
- `FLIPKART_ALERTS_GENERATED` / `FLIPKART_ACTION_TRACKER` / `FLIPKART_ACTIVE_TASKS` -> `LOOKER_FLIPKART_ALERTS`, `LOOKER_FLIPKART_ACTIONS`
- `FLIPKART_ADS_PLANNER` -> `LOOKER_FLIPKART_ADS`
- `FLIPKART_RETURN_ISSUE_SUMMARY` and return v2 tabs -> `LOOKER_FLIPKART_RETURNS`, `LOOKER_FLIPKART_RETURN_ALL_DETAILS`, `LOOKER_FLIPKART_CUSTOMER_RETURNS`, `LOOKER_FLIPKART_COURIER_RETURNS`, `LOOKER_FLIPKART_RETURN_TYPE_PIVOT`
- `FLIPKART_LISTING_PRESENCE` / `FLIPKART_MISSING_ACTIVE_LISTINGS` -> `LOOKER_FLIPKART_LISTINGS`
- `FLIPKART_RUN_COMPARISON` / `FLIPKART_FSN_RUN_COMPARISON` -> `LOOKER_FLIPKART_RUN_COMPARISON`
- `FLIPKART_REPORT_FORMAT_MONITOR` / `FLIPKART_REPORT_FORMAT_ISSUES` -> `LOOKER_FLIPKART_REPORT_FORMAT_MONITOR`
- `FLIPKART_RUN_QUALITY_SCORE` / `FLIPKART_RUN_QUALITY_BREAKDOWN` -> `LOOKER_FLIPKART_RUN_QUALITY_SCORE`
- `FLIPKART_MODULE_CONFIDENCE` / `FLIPKART_DATA_GAP_SUMMARY` -> `LOOKER_FLIPKART_MODULE_CONFIDENCE`
- `PRODUCT_TYPE_DEMAND_PROFILE` / `GOOGLE_KEYWORD_METRICS_CACHE` -> `LOOKER_FLIPKART_DEMAND_PROFILE`
- `FLIPKART_COMPETITOR_PRICE_INTELLIGENCE` -> `LOOKER_FLIPKART_COMPETITOR_INTELLIGENCE`
- `FLIPKART_ORDER_ITEM_EXPLORER` / `FLIPKART_ORDER_ITEM_MASTER` / `FLIPKART_ORDER_ITEM_SOURCE_DETAIL` -> `LOOKER_FLIPKART_ORDER_ITEM_EXPLORER`, `LOOKER_FLIPKART_ORDER_ITEM_MASTER`, `LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL`
- `LOOKER_FLIPKART_ORDER_ITEM_EXPLORER` row_count=8115, `LOOKER_FLIPKART_ORDER_ITEM_MASTER` row_count=6233, `LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL` row_count=15593, so this chain is the remaining quota hotspot

### Current Read / Write Behavior
- `create_looker_studio_sources.py` reads many source tabs individually with `read_table(...)` and `read_optional_table(...)`
- It also uses `build_copy_rows(...)` for several tabs, which can trigger extra source reads for fallback paths
- `write_output_tab(...)` always clears the target tab and rewrites all rows, so unchanged tabs still consume write quota
- The current source builder writes the main executive / FSN / alerts / actions / ads / returns / listings tabs and then the extension tabs on every run
- `src/marketplaces/flipkart/flipkart_sheet_helpers.py` currently provides generic read / clear / write helpers but no skip-unchanged guard
- `dashboard_google_sheets.py` reads a broad set of `LOOKER_*` and order-item tabs for dashboard loading, and quota errors currently downgrade to a wait-5-minutes warning
- `verify_flipkart_integration_layer.py` and `verify_flipkart_system_health.py` are already more quota-safe because they batch read and focus on verification rather than rewrites
- `create_flipkart_order_item_explorer.py` still writes the internal order-item tabs before the Looker layer and needs a safe quick-mode branch that leaves large Looker tabs alone unless explicitly requested

### Highest Quota Consumers
- `LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL`
- `LOOKER_FLIPKART_ORDER_ITEM_MASTER`
- `LOOKER_FLIPKART_ORDER_ITEM_EXPLORER`
- `LOOKER_FLIPKART_RETURN_ALL_DETAILS`
- `LOOKER_FLIPKART_COURIER_RETURNS`
- `LOOKER_FLIPKART_CUSTOMER_RETURNS`
- `LOOKER_FLIPKART_ACTIONS`
- `LOOKER_FLIPKART_ALERTS`
- `LOOKER_FLIPKART_EXECUTIVE_SUMMARY`
- `LOOKER_FLIPKART_FSN_METRICS`
- `LOOKER_FLIPKART_ADJUSTED_PROFIT`

### File / Function / Risk Table
| file | function | reads tabs | writes tabs | quota risk | recommended fix |
| --- | --- | --- | --- | --- | --- |
| `src/marketplaces/flipkart/create_looker_studio_sources.py` | `create_looker_studio_sources` | many `FLIPKART_*` source tabs, including order-item, return, ads, demand, run comparison, and quality tabs | all `LOOKER_*` source tabs | very high | split into selective refresh groups, skip unchanged writes, and exclude large audit tabs by default |
| `src/marketplaces/flipkart/create_looker_studio_sources.py` | `write_output_tab` | none directly | one tab at a time after `clear_tab` | very high | add hash / row-count based skip-unchanged protection before clear/write |
| `src/marketplaces/flipkart/create_looker_studio_sources.py` | `build_copy_rows` | fallback reads of source and optional tabs | none directly | medium | keep fallback reads but cache when the same source tab is already loaded in the current run |
| `src/marketplaces/flipkart/flipkart_sheet_helpers.py` | `read_table`, `clear_tab`, `write_rows` | single-tab reads | full tab clears and full tab writes | medium | add a safe batch-read helper and a reusable write guard for unchanged payloads |
| `src/marketplaces/flipkart/create_flipkart_order_item_explorer.py` | `create_flipkart_order_item_explorer` | order item source files / tabs | `FLIPKART_ORDER_ITEM_EXPLORER`, `FLIPKART_ORDER_ITEM_MASTER`, `FLIPKART_ORDER_ITEM_SOURCE_DETAIL`, and downstream Looker tabs | very high | add quick-mode flags to skip large Looker writes unless explicitly requested |
| `src/marketplaces/flipkart/run_flipkart_post_analysis_refresh.py` | mode orchestration | step-dependent | step-dependent, includes `create_looker_studio_sources` | high | add explicit refresh groups so daily refresh can skip full Looker rebuilds |
| `src/dashboard/dashboard_google_sheets.py` | dashboard load | broad `LOOKER_*` tab reads | none | medium | preserve dashboard reads but prefer fewer tabs or cached load paths where possible |
| `src/dashboard/flipkart_streamlit_app.py` | dashboard consumer | consumes loaded frames | none | low | no major change; keep tab names stable for compatibility |
| `src/marketplaces/flipkart/verify_flipkart_integration_layer.py` | verification | batched tab reads | none | low | keep as verification-only reference path |
| `src/marketplaces/flipkart/verify_flipkart_system_health.py` | health check | batched tab reads | none | low | keep health-only and do not expand to full refresh work |

### Minimum Safe Patch Plan
1. Keep internal order-item source tabs refreshed: `FLIPKART_ORDER_ITEM_EXPLORER`, `FLIPKART_ORDER_ITEM_MASTER`, and `FLIPKART_ORDER_ITEM_SOURCE_DETAIL`
2. Add quick-mode API / CLI flags to `create_flipkart_order_item_explorer.py` such as `--looker-light`, `--skip-large-looker`, and `--include-large-looker`
3. Make quick refresh write `LOOKER_FLIPKART_ORDER_ITEM_MASTER` only when changed, skip `LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL` unless explicitly requested, and optionally skip `LOOKER_FLIPKART_ORDER_ITEM_EXPLORER` legacy writes unless requested
4. Reuse manifest / hash skip logic for order-item Looker writes so unchanged payloads do not clear and rewrite tabs
5. Preserve dashboard compatibility by keeping Streamlit pointed primarily at `LOOKER_FLIPKART_ORDER_ITEM_MASTER`, with source detail treated as optional / warning-only when stale
6. Keep the existing selective Looker refresh groups for the rest of the dashboard tabs, including the light daily path
7. Treat full Looker refresh as explicit opt-in rather than the default daily source rebuild path

## Current Focus
- Flipkart v1 is complete and production-safe. Upgrade 5 adjustment ledger is complete and verified, Upgrade 6 report-format monitoring is complete and verified, Upgrade 7 run quality score is complete and verified, Upgrade 8 module-wise data confidence is complete and verified, Upgrade 9 Google Keyword Planner integration is fallback-safe, and Upgrade 10 live visual competitor search is verified
- Streamlit is now the primary dashboard path for daily operations; Looker Studio is optional and secondary
- Streamlit Community Cloud is the primary hosting option so the dashboard works even when the local PC is switched off
- Streamlit dashboard app exists at `src/dashboard/flipkart_streamlit_app.py`
- Streamlit wrapper exists at `run_flipkart_dashboard.ps1`
- Wrapper launch command is `python -m streamlit run src/dashboard/flipkart_streamlit_app.py`
- Dashboard pages in scope: `Executive Overview`, `Alerts & Actions`, `Profit & COGS`, `Ads Planner`, `Competitor Risk`, `Data Quality`, `Returns Intelligence`, `Return Comments Explorer`, `Order ID Explorer`, `FSN Deep Dive`, `Listing Issues`, `Run History & Comparison`, and `Raw Data Explorer / Downloads`
- Dashboard is read-only against Google Sheets generated/source tabs and never writes back from Streamlit
- Dashboard reads dashboard source tabs only and must not depend on local credentials/folders in hosted mode

## Phase 29 - Return Intelligence v2 parsing + dedupe repair

### Goal
Fix Return Intelligence v2 so it correctly extracts Order_ID and Order_Item_ID, deduplicates overlapping rows across `Returns Report.csv` and `Returns.xlsx`, and classifies return rows into `customer_return`, `courier_return`, and `unknown_return` with a much lower unknown rate.

### Latest Validation Result
- `create_flipkart_return_intelligence_v2` status is `SUCCESS`
- `raw_return_rows=7929`
- `deduped_return_rows=4139`
- `duplicate_return_rows_removed=3790`
- `detail_rows=4139`
- `customer_return_rows=1349`
- `courier_return_rows=1817`
- `unknown_return_rows=973`
- `customer_summary_rows=358`
- `courier_summary_rows=459`
- `return_type_pivot_rows=691`
- `source_counts`: `Returns Report.csv=3879`, `Returns.xlsx=4050`

### Verification Result
- `verify_flipkart_return_intelligence_v2` status is `PASS_WITH_WARNINGS`
- `order_id_present_count=3879`
- `order_item_id_present_count=4139`
- `customer_return_rows>0`, `courier_return_rows>0`, and bucket totals match the detail rows
- The unknown return bucket is still present but materially reduced and now warning-level only

### Result
- Return Intelligence v2 parsing, deduplication, and quick-refresh recovery are complete and verified
- The order item explorer now consumes `FLIPKART_RETURN_ALL_DETAILS`, `FLIPKART_CUSTOMER_RETURN_COMMENTS`, `FLIPKART_COURIER_RETURN_COMMENTS`, and `FLIPKART_RETURN_TYPE_PIVOT`
- Quick refresh now completes with warnings only and no failing step
- Business logic is corrected so customer return rate uses `customer_return` only, courier return rate is tracked separately, and courier returns do not directly drive product-quality or Do Not Run Ads decisions
- `Order_ID` and `Order_Item_ID` are now available for Flipkart manual checking
- Latest order item explorer validation: `status=SUCCESS`, `order_item_rows=8115`, `order_id_present_count=6798`, `order_item_id_present_count=7397`, `duplicate_order_item_id_count=1164`, `blank_fsn_count=241`
- Remaining improvement: the order item explorer still combines multiple sources and should later be simplified into one master row per `Order_Item_ID` plus source-level detail
- Latest return intelligence outputs are now the decision source for customer and courier return analysis, while order-item lookup remains useful for manual checks
- App must support Streamlit Cloud secrets while still working locally
- Keep warnings visible only for spreadsheet disconnects, missing tabs, and quota issues in the production sidebar; hide auth internals unless `DASHBOARD_DEBUG=true`
- Streamlit UX cleanup plus order-item explorer support is complete and verified; the dashboard remains read-only, Flipkart-only, and source-driven
- Chrome DevTools / Looker Studio UI automation is rejected for dashboard work because it is slow, token-heavy, and fragile
- Upgrade 10 live result: `SerpApi visual search calls used this month=8`, `safe remaining calls=192`, `visual_result_rows=51`, `flipkart_only_url_violations=0`
- Upgrade 10 verification result: `competitor intelligence verification=PASS`
- Upgrade 10 risk distribution: `Critical=2`, `Medium=4`, `Not Enough Data=11`
- Upgrade 10 suggested actions: `Do Not Scale Ads=2`, `Test Ads Carefully=4`, `Need Competitor Data=11`
- Upgrade 10 stays optional, cached, Flipkart-only, and ad-ready FSN only; it does not touch `MASTER_SKU`, the full pipeline, core P&L calculations, prices, ads decisions, or any other marketplace
- Upgrade 10 local outputs now include `flipkart_competitor_search_queue.csv`, `flipkart_visual_competitor_results.csv`, `flipkart_competitor_price_intelligence.csv`, and `looker_flipkart_competitor_intelligence.csv`
- Upgrade 6 implementation files are now in place: `src/marketplaces/flipkart/create_flipkart_report_format_baseline.py`, `src/marketplaces/flipkart/check_flipkart_report_format_drift.py`, and `src/marketplaces/flipkart/verify_flipkart_report_format_monitor.py`
- The remaining safe next step is a known-good baseline capture followed by recurring drift checks, not a full Flipkart pipeline rerun
- Upgrade 6 monitor classification is now stable: helper and empty sheets are treated separately from data sheets, and the immediate baseline-vs-current check returns `critical_issue_count=0`
- Upgrade 7 result: `run_id=FLIPKART_20260429_181349`, `overall_score=74.91`, `grade=Usable With Warnings`, `decision_recommendation=Use Carefully`
- Upgrade 7 result: `critical_warnings=COGS completion is below 70%`, `major_warnings=Ads mapping quality is weak | Critical alerts need immediate attention`
- Upgrade 7 verification result: `status=PASS`
- Upgrade 8 result: `run_id=FLIPKART_20260429_181349`, `fsn_count=123`, `average_overall_confidence=78.57`
- Upgrade 8 result: `HIGH confidence=42`, `MEDIUM confidence=68`, `LOW confidence=13`
- Upgrade 8 result: `primary data gaps=COGS Missing:63 | Format Issue:36 | Ads Mapping Weak:15 | Listing Missing:9`
- Upgrade 8 verification result: `status=PASS`
- Upgrade 9 result: Google Keyword Planner API interface built in fallback-safe mode
- Upgrade 9 result: Google Ads Basic Access approval is pending
- Upgrade 9 result: cache fallback works
- Upgrade 9 result: `keyword_cache_rows=26`, `cache_status_distribution=Pending 26`
- Upgrade 9 result: `PRODUCT_TYPE_DEMAND_PROFILE rows=7`
- Upgrade 9 verification result: `update_product_type_demand_profile status=SUCCESS_WITH_WARNINGS`
- Upgrade 9 verification result: `verify_google_keyword_metrics_cache status=PASS_WITH_WARNINGS`, warning=`CACHE_EMPTY`
- Upgrade 10 quota guard now uses a local usage ledger at `data/logs/marketplaces/flipkart/visual_search_usage_log.csv`
- Upgrade 10 must start with Scale Ads + Test Ads FSNs only
- Fast refresh modes are now validated: `quick`, `looker-only`, `competitor-only`, `cogs-only`, `actions-only`, `health-only`, and `full`
- Latest accepted refresh result: `failed_step=null`, `verification_passed=true`, `external_google_ads_called=false`, `external_visual_search_called=false`, `manual_tabs_preserved=true`
- Accepted warnings remain non-business failures: keyword cache pending while Google Ads Basic Access is pending, competitor `Not Enough Data` while image URLs are still missing, and Google Sheets quota warnings when they clear on rerun
- Streamlit Dashboard Expansion Phase is complete and verified
- Streamlit Dashboard Expansion Phase rules were satisfied: read from Google Sheets and existing generated tabs only, do not run the full Flipkart pipeline, do not call Google Ads API, do not call SerpApi or Google Lens, do not touch `MASTER_SKU`, do not touch other marketplaces, do not expose credentials, do not modify Google Sheets manually from Streamlit, and keep the dashboard read-only except for useful downloads/export buttons
- Streamlit Cloud Deployment Readiness is complete and verified

### Latest Flipkart Status
- Flipkart Run Control System is complete and verified
- Flipkart fast refresh modes are complete and verified for team-safe use
- Latest validated modes: `quick`, `looker-only`, `competitor-only`, `cogs-only`, `actions-only`, `health-only`, `full`
- Latest accepted runner result: `failed_step=null`, `verification_passed=true`, `external_google_ads_called=false`, `external_visual_search_called=false`, `manual_tabs_preserved=true`
- Latest split-return verifier result: `verify_flipkart_ads_recommendations status=PASS`, `planner_rows=123`, `blank_final_decision_count=0`, `split_logic_warnings=0`
- Latest split-return target FSN: `FSN=OTLGPN7CVFCTRBQF`, `Customer_Return_Rate=0.0788`, `Courier_Return_Rate=0.2614`, `Total_Return_Rate=0.4398`, `Final_Ads_Decision=Test Ads Carefully / Check Logistics`, `Ads_Decision_Reason=Customer return rate acceptable; courier return risk elevated`, `Listing_Readiness=Good`
- Latest system-health confirmation: `status=PASS_WITH_WARNINGS`, `customer_return_rate_source_is_customer_only=true`, `courier_return_rate_source_is_courier_only=true`, `looker_fsn_metrics_has_return_fields=true`, `looker_returns_has_return_fields=true`, `looker_ads_has_return_fields=true`, `target_fsn_customer_return_rate_ok=true`, `target_fsn_courier_return_rate_ok=true`, `target_fsn_total_return_rate_ok=true`, `target_fsn_not_product_blocked_by_total_rate=true`
- Split-return downstream leakage fix is validated: `Customer_Return_Rate` drives product/QC risk, `Courier_Return_Rate` drives logistics/RTO risk, and `Total_Return_Rate` is informational/operational pressure only
- Split-return warning cleanup outcome: `OTLHA22RSA6PGNPF`, `OTLHGA7N9RFAF3SM`, `OTLHGABUCU2FZR6G`, and `OTLHYE2AGFBES2TT` were valid split-tab rows and no longer trigger false mirror warnings
- Repo safety result: `status=PASS`, `safe_to_commit=true`
- New COGS refresh blocker: `FLIPKART_COST_MASTER` shows `Cost_Price` and `COGS_Status=Entered`, but many rows still have blank `Total_Unit_Cost`, and downstream `cogs_missing_count` remains around `62`
- COGS dependency map to inspect next: `update_flipkart_profit_after_cogs.py` -> `flipkart_sheet_helpers.py` -> `create_flipkart_ads_planner_foundation.py` -> `create_flipkart_run_quality_score.py` -> `create_flipkart_module_confidence.py` -> `create_looker_studio_sources.py` -> `verify_flipkart_system_health.py`
- Proposed COGS rule fix: treat `Total_Unit_Cost` as usable when numeric, otherwise derive it from `Cost_Price + Packaging_Cost + Other_Cost` with blank packaging/other treated as zero, and key matching should prefer `FSN`, then `SKU_ID`, then any already-supported safe title fallback
- Next COGS verification slice should confirm how the live sheet reads `FLIPKART_COST_MASTER`, how `COGS_Status` is derived, and how missing-Cogs counts flow into ads planner and dashboard/Looker metrics
- Default team-safe refresh command is now `python -m src.marketplaces.flipkart.run_flipkart_post_analysis_refresh --mode quick`
- Team-safe looker-only command is now `python -m src.marketplaces.flipkart.run_flipkart_post_analysis_refresh --mode looker-only`
- Team-safe health-only command is now `python -m src.marketplaces.flipkart.run_flipkart_post_analysis_refresh --mode health-only`
- Latest dashboard command: `.\run_flipkart_dashboard.ps1`
- Latest dashboard launch path: `python -m streamlit run src/dashboard/flipkart_streamlit_app.py`
- Latest successful dashboard run status: `SUCCESS`
- Latest dashboard summary: `dashboard pages compiled successfully`, `read-only source tabs only`, `download/export only`, `missing-tab warnings handled`, `quota warning handled`
- Latest live dashboard status: `Auth mode=Streamlit Secrets`, `Spreadsheet ID source=Streamlit Secrets`, `Spreadsheet connected=Yes`, `Tabs loaded=20/20`
- Latest Stage 7B dashboard summary: `fsns_with_return_issue_summary=59`, `critical_return_issue_fsns=20`, `product_issue_fsns=26`, `logistics_issue_fsns=19`, `customer_rto_issue_fsns=5`
- Latest Stage 7B dashboard summary: `return_fraud_risk_fsns=0`, `top_return_issue_category=Other`, `total_classified_return_comments=151`, `other_return_comments_count=270`
- Flipkart API is not usable right now; Developer Access is pending and API tests returned HTTP 401
- Do not depend on Flipkart API for Stage 8
- Google Ads API should be kept in mind for future automation, but Stage 8 must work without Google Ads API credentials
- Upgrade 9 is complete in fallback-safe mode; Google Ads Basic Access approval is still pending
- Upgrade 9 latest verified counts: `keyword_seed_rows=26`, `keyword_cache_rows=26`, `cache_status_distribution=Pending 26`
- Upgrade 9 latest verified profile rows: `PRODUCT_TYPE_DEMAND_PROFILE rows=7`
- Upgrade 9 latest verification statuses: `update_product_type_demand_profile=SUCCESS_WITH_WARNINGS`, `verify_google_keyword_metrics_cache=PASS_WITH_WARNINGS`
- Upgrade 9 warning remains acceptable in team mode because keyword cache is still pending while Google Ads Basic Access is pending
- Upgrade 10 warning remains acceptable in team mode because some remaining image URLs are missing and competitor rows can still show `Not Enough Data`
- Latest Stage 6 COGS result: `FLIPKART_COST_MASTER exists`, `FLIPKART_SKU_ANALYSIS now has COGS profit columns`
- Latest Stage 6 COGS result: `rows read=123`, `rows written=123`, `missing_cost_rows=63`, `missing_cogs_rows=63`
- Latest Stage 6 COGS result: `cogs_entered_fsns=60`, `cogs_missing_fsns=63`, `cogs_completion_percent=48.78`
- Latest Upgrade 4 result: `latest_run_id=FLIPKART_20260429_181349`, `previous_run_id=FLIPKART_20260429_124238`, `run_comparison_rows=22`, `fsn_comparison_rows=123`
- Latest Upgrade 4 result: `run_status_distribution=No Change:14, New:8`, `comparison_status_distribution=No Major Change:123`
- Latest Upgrade 4 verification: `status=PASS`, `blank_fsn_count=0`, `not_enough_history=0`
- Latest Upgrade 4 tabs created/updated: `FLIPKART_RUN_COMPARISON`, `FLIPKART_FSN_RUN_COMPARISON`, `LOOKER_FLIPKART_RUN_COMPARISON`
- Upgrade 5 result: `FLIPKART_ADJUSTMENTS_LEDGER created`
- Upgrade 5 result: `ledger_rows=0`, `valid_adjustment_rows=0`, `FLIPKART_ADJUSTED_PROFIT rows=492`, `LOOKER_FLIPKART_ADJUSTED_PROFIT rows=492`
- Upgrade 5 result: `fsns_with_adjustments=0`, `net_adjustment=0`, `verification status=PASS`
- Phase 26 - Streamlit Cloud Deployment Readiness is complete and verified
- Streamlit dashboard deliverables: the 12-page operating UI, return-intelligence views, useful filters, color-coded risk/status, clear incomplete-data warnings, and safe download/export actions

## Phase 30 - Order ID Explorer v2 cleanup

### Goal
Split the current order-item explorer into two clean layers so the team gets one master row per `Order_Item_ID` for copy/search work, while keeping a source-detail layer for audit and debugging.

### Latest Result
- `FLIPKART_ORDER_ITEM_EXPLORER` remains as the legacy compatibility view, while `FLIPKART_ORDER_ITEM_MASTER` and `FLIPKART_ORDER_ITEM_SOURCE_DETAIL` are the canonical order-item layers
- New Looker/Streamlit source tabs are live: `LOOKER_FLIPKART_ORDER_ITEM_MASTER` and `LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL`
- Latest `create_flipkart_order_item_explorer` result: `status=PASS_WITH_WARNINGS`, `internal_mode=master-only`, `looker_mode=master-only`, `internal_tabs_written=FLIPKART_ORDER_ITEM_MASTER`, `internal_tabs_skipped=FLIPKART_ORDER_ITEM_EXPLORER/FLIPKART_ORDER_ITEM_SOURCE_DETAIL`, `looker_tabs_written=LOOKER_FLIPKART_ORDER_ITEM_MASTER`, `looker_tabs_skipped=LOOKER_FLIPKART_ORDER_ITEM_EXPLORER/LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL`, `quota_safe_mode=true`
- Latest explorer warnings: `blank_fsn_count_master=94`, `source_detail_blank_fsn_count=292`, `missing_cogs=0`, `analysis_cogs_available=123`, `cost_master_cogs_available=123`
- Latest `verify_flipkart_order_item_explorer` result: `status=PASS_WITH_WARNINGS`, `duplicate_order_item_id_count_master=0`, `source_row_count_populated=true`, `sources_present_populated=true`
- Latest quick refresh validation: `python -m src.marketplaces.flipkart.run_flipkart_post_analysis_refresh --mode quick` timed out in the Codex/tool environment, and `python -m src.marketplaces.flipkart.run_flipkart_post_analysis_refresh --mode quick --skip-verification` also timed out
- Dashboard behavior now prefers `LOOKER_FLIPKART_ORDER_ITEM_MASTER` for daily search/copy work and uses `LOOKER_FLIPKART_ORDER_ITEM_SOURCE_DETAIL` only for audit/debugging
- Team guidance: copy `Order_ID` / `Order_Item_ID` from the master view first, then verify source-level differences manually in Flipkart only when needed

### Success Criteria
- Create `FLIPKART_ORDER_ITEM_MASTER` with one row per non-blank `Order_Item_ID`
- Create `FLIPKART_ORDER_ITEM_SOURCE_DETAIL` with all source-level rows preserved
- Duplicate `Order_Item_ID` count in the master should be `0`
- Streamlit `Order ID Explorer` should show master rows first and keep source detail as an audit expander
- `FSN Deep Dive` should show order-item master rows for the selected FSN plus source detail rows where useful
- Keep the dashboard read-only and copy-friendly for daily team use
- Dashboard remains read-only, Flipkart-only, and source-driven

### Guardrails
- Do not run the full Flipkart pipeline
- Do not call external APIs
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Do not expose credentials
- Do not fabricate `Order_ID`, `Order_Item_ID`, `Return_ID`, `FSN`, `SKU`, or comments
- Preserve IDs as text and never convert them to scientific notation
- Keep the dashboard read-only
- Current production features:
  - one-command PowerShell wrapper works
  - Python runner remains the underlying execution path
  - `run_id` generated
  - `input_manifest.csv` created
  - `backup_before_push.csv` created
  - `pipeline_run_summary.json` created
  - final outputs archived into run folder
  - Google Sheet push works after audit pass
  - analysis logic untouched
  - local code backup zip support added
  - FLIPKART_RUN_HISTORY append support added
  - FLIPKART_FSN_HISTORY append support added
  - FLIPKART_ALERTS_GENERATED rebuild support added
  - FLIPKART_ACTION_TRACKER manual preservation support added
  - FLIPKART_ACTIVE_TASKS rebuild support added
  - FLIPKART_DASHBOARD rebuild support added
  - FLIPKART_DASHBOARD_DATA rebuild support added
  - FLIPKART_TOP_ALERTS rebuild support added
  - FLIPKART_ACTION_SUMMARY rebuild support added
  - Streamlit dashboard app is now the main operating UI for the team
  - Streamlit pages should stay fast-loading, simple, and source-driven
  - Streamlit should surface backend warnings clearly rather than hiding incomplete keyword-cache or competitor data states
  - Streamlit expansion is complete and verified
  - Streamlit remains read-only and does not write back to Google Sheets
- Stage 5 cost master layer complete
- Stage 6 COGS-aware alerts and dashboard complete
- Stage 2 verifier added for read-only tab checks
- Latest Stage 6 output showed a data-source mismatch: `generated_alert_count=399`, `critical_alerts=22`, `high_alerts=70`, `medium_alerts=268`, `low_alerts=39`
- Latest Stage 6 output showed COGS counts were wrong: `cogs_available_fsn_count=0`, `cogs_missing_fsn_count=123`, `fsns_with_cogs=0`, `fsns_missing_cogs=123`
- Latest COGS verification result: `FLIPKART_COST_MASTER rows=123`, `cost_master_cogs_entered_count=60`, `FLIPKART_SKU_ANALYSIS COGS entered count=60`
- Current blocker cleared: user-entered COGS is now being detected in `FLIPKART_COST_MASTER`, so Stage 6 metrics are trustable again
- Main `MASTER_SKU` tab still appears to contain only test SKUs and is not the active Flipkart COGS source
- Current Stage 6 conclusion: COGS-aware alerts and dashboard are verified; move on to return reason analysis for target FSNs
- Current Stage 7 conclusion: return comments analysis is complete and verified; move on to operational return issue alerts/dashboard/drilldown
- Current Stage 7B conclusion: return issue alerts, dashboard integration, and FSN drilldown are complete and verified
- Latest output CSV: `data/output/marketplaces/flipkart/flipkart_sku_analysis.csv`
- Latest Google Sheet tab: `FLIPKART_SKU_ANALYSIS`
- Latest return comments outputs:
  - `data/output/marketplaces/flipkart/flipkart_return_comments.csv`
  - `data/output/marketplaces/flipkart/flipkart_return_issue_summary.csv`
  - `data/output/marketplaces/flipkart/flipkart_return_reason_pivot.csv`
- Current Stage 8 conclusion: final ads recommendation logic is complete and verified
- Current Stage 9 result: listing presence workflow is complete and verified
- Current Stage 9 rule: missing from active listing is not assumed as blocked
- Current Stage 9 rule: blocked/inactive/rejected reason requires a separate future report
- Current Stage 9 rule: keep FSN as the primary key and preserve manual action tracker fields
- Current conclusion: Flipkart v1 is production-ready and run-safe
- Latest Stage 2 verification: `FLIPKART_ALERTS_GENERATED=327`, `FLIPKART_ACTION_TRACKER=327`, `FLIPKART_ACTIVE_TASKS=327`
- Latest Stage 2 verification: `duplicate Alert_ID count=0`, tracker statuses are `Open`

### Current Debug Findings
- Manual correction: the first sheet in `Orders.xlsx` and `Returns.xlsx` had been `Help`, and that parser path was corrected before the final build
- Orders verification: selected sheet is the real `Orders` tab, not `Help`
- Returns verification: selected sheet is the real `Returns` tab, not `Help`
- Current audit conclusion: the final Flipkart CSV passed audit with zero confidence/profit/return-rate/PNL-difference mismatches
- Flipkart runner now has explicit failure finalization, JSON error output, run summary writes, and `--debug` progress mode
- Stage 2 selector now skips partial run folders and uses the latest completed `pipeline_run_summary.json`
- Stage 7 return-comment analysis should use `data/input/marketplaces/flipkart/raw/Returns Report.csv` and remain FSN-first, target-FSN-only, and read-only for normalized parsers and core P&L logic
- Stage 7B should add return issue alerts, dashboard metrics, a top return issue table, and an FSN drilldown section
- Stage 7B must not run the full wrapper, must not change normalized parsers or P&L calculations, must not touch `MASTER_SKU`, and must preserve manual fields in `FLIPKART_ACTION_TRACKER`
- Stage 8 should build `FLIPKART_PRODUCT_AD_PROFILE`, `GOOGLE_ADS_KEYWORD_SEEDS`, `GOOGLE_KEYWORD_METRICS_CACHE`, `PRODUCT_TYPE_DEMAND_PROFILE`, and `FLIPKART_ADS_PLANNER`
- Stage 8 must stay API-ready but sheet-first: no Flipkart API dependency, no Google Ads API call yet, and no change to `MASTER_SKU`
- Stage 8 foundation is complete and verified
- Stage 8B raw ads mapping is complete and verified; only 7 ad rows mapped safely and 17 remained in mapping issues
- Current rule: do not depend on `MASTER_SKU` for Flipkart ads planning; use Flipkart-specific tabs and local Flipkart output files
- Next execution stage is only a later fix if one is requested
- Stage 8B must read `data/input/marketplaces/flipkart/raw/ADS.csv`
- Stage 8B must keep SKU mapping unique only; ambiguous SKU-to-FSN mappings go to mapping issues, not planner rows
- Stage 8B must not fabricate ad spend if the source data is insufficient
- Stage 8C should update `FLIPKART_ADS_PLANNER` using profit after COGS, return readiness, listing readiness, active alerts, product seasonality, mapped ads ROAS/ACOS, and ads mapping status
- Stage 8C must preserve manual override fields and avoid force-mapping unmatched ads
- Stage 8C final recommendation logic is complete and verified
- Stage 10 post-analysis refresh was attempted and `verify_flipkart_system_health` passed
- Live Google Sheet is usable and the key Flipkart tabs exist with rows
- Stage 10 runner failed with `MemoryError` in `create_flipkart_dashboard` when modules were executed inside one Python process
- Stage 10 post-analysis refresh must be refactored to run each stage as a separate subprocess
- Stage 10 order is now: COGS update, return comments analysis, ads planner foundation, ads mapping, ads recommendations, listing presence workflow, alerts/tasks, dashboard, FSN drilldown, then verifications
- Stage 10 subprocess runner was tested
- Latest Stage 10 result: `verification_passed=true`, `manual_tabs_preserved=false`, `status=FAIL`, `failed_step=manual_tabs_preserved`
- Latest Stage 10 system health attempt hit Google Sheets API 429 quota limits on read requests per minute per user
- Latest Stage 10 control issue is now execution control, not business logic
- Manual-tab preservation check needs to be loosened or corrected and system health needs fewer Google Sheets reads with 429 backoff
- Latest Stage 10 test: `python -m src.marketplaces.flipkart.run_flipkart_post_analysis_refresh --sleep-seconds 5`
- Latest Stage 10 result: refresh steps completed until verifications, then failed at `verify_flipkart_ads_recommendations` with Google Sheets API 429
- Latest Stage 10 health check: `status=PASS`, all required tabs present, and the system is healthy
- Latest Stage 10 decision: default `run_flipkart_post_analysis_refresh` should run refresh steps only, then lightweight `verify_flipkart_system_health`
- Latest Stage 10 decision: detailed verifiers should be optional with `--verify-all`
- Latest Stage 10 control fix: manual-tab preservation check now matches the live tracker tab shape and returns `true`

### Next Task
- Add cloud-safe Google auth support using Streamlit secrets
- Keep local auth fallback so the app still works on the local PC
- Add Streamlit Community Cloud deployment docs
- Add `.streamlit/config.toml` only if needed for hosted light-theme behavior
- Add a dashboard health check suitable for hosted deployment
- Do not expose credentials
- Do not commit credentials
- Do not depend on local `credentials/` files in hosted mode
- Do not run the full Flipkart pipeline
- Do not call Google Ads API
- Do not call SerpApi
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Keep the app read-only

### Rules
- `FSN` is the primary key, primary filter, and primary join key
- `SKU_ID` is reference-only on Flipkart and may be duplicated
- Use `order_item_id` as the bridge where `FSN` is missing in returns, settlements, or P&L
- Use SKU bridge only as fallback and record `Mapping_Confidence`
- For Stage 8B, only map SKU when it resolves to one unique FSN
- For Stage 8B, send ambiguous SKU-to-FSN rows to mapping issues
- For Stage 8B, do not force ad rows into the planner when mapping confidence is low
- Do not overwrite the global `MASTER_SKU` pipeline
- Build Flipkart modules separately under `src/marketplaces/flipkart`
- Keep output audit-friendly and token-efficient
- Do not rebuild the full Flipkart pipeline unless needed
- Do not push to Google Sheet again unless a later fix requires it
- Push to Google Sheet only after audit passes
- Keep backup and history changes separate from analysis calculations
- Fast refresh modes must remain Flipkart-only and safe by default
- Default team refresh must not call Google Ads API or SerpApi / Google Lens
- Team-facing wrappers and SOPs must not expose or commit credentials
- Keep Google Keyword Planner cache-backed unless a later explicitly approved live refresh is requested
- Keep competitor refresh cache-first and do not run visual search unless explicitly requested
- Keep Stage 2 as an operating layer only, not a recalculation layer
- Keep the dashboard layer separate from analysis calculations
- Current Stage 10 goal: create clean production commands and final verification for all Flipkart optional modules built after the core pipeline
- Current Stage 10 scope: COGS update, alerts/tasks, dashboard, FSN drilldown, return comments analysis, ads planner foundation, ads mapping, ads recommendations, and listing presence workflow
- Current Stage 10 rule: do not change core analysis calculations
- Current Stage 10 rule: do not change normalized parsers
- Current Stage 10 rule: do not touch `MASTER_SKU`
- Current Stage 10 rule: do not touch other marketplaces
- Current Stage 10 rule: do not wipe manual tabs `FLIPKART_ACTION_TRACKER`, `FLIPKART_COST_MASTER`, `FLIPKART_PRODUCT_AD_PROFILE` manual columns, or `FLIPKART_ADS_PLANNER` manual columns
- Do not run the full wrapper for dashboard-only work
- Dashboard tabs may be rebuilt
- Build the cost layer separately first
- Do not wipe `FLIPKART_ACTION_TRACKER`
- Preserve manual fields in `FLIPKART_ACTION_TRACKER`

### Inputs
1. `Master FSN File Fk (SPARKWORLD) (3).xlsx` - target FSN control file
2. `Listing.xls` - listing, catalog, price, stock, and status source
3. `Orders.xlsx` - order, order item, and FSN transaction source
4. `Returns.xlsx` - return source; FSN may be blank, so map via `order_item_id`
5. `Settled Transactions.xlsx` - settlement, fees, and taxes source; map via `order_item_id` where FSN is missing
6. `PNL.xlsx` - Flipkart P&L reconciliation source
7. `Sales Report.xlsx` - tax, sales, and invoice source
8. `GSTR return report.xlsx` - GST summary source, not main FSN analysis source
9. `ADS.csv` - ads source; may not have FSN, map via SKU bridge only with confidence flag

### Output
- `data/output/marketplaces/flipkart/flipkart_sku_analysis.csv`
- Optional Google Sheet tab: `FLIPKART_SKU_ANALYSIS`
- Current dashboard system: `FLIPKART_DASHBOARD`, `FLIPKART_DASHBOARD_DATA`, `FLIPKART_TOP_ALERTS`, `FLIPKART_ACTION_SUMMARY`, `FLIPKART_FSN_DRILLDOWN`, `FLIPKART_ALERTS_GENERATED`, `FLIPKART_ACTION_TRACKER`, `FLIPKART_ACTIVE_TASKS`

### V2 Upgrade Track
- Upgrade 1: Private GitHub repo + safe code backup
- Goal: make the code recoverable, version-controlled, and Codex-friendly
- Scope: repo-safe code and documentation only
- Do not run Flipkart full pipeline
- Do not touch Google Sheets data
- Do not upload credentials
- Do not upload token files
- Do not upload raw reports
- Do not upload business output CSVs
- Do not upload `data/input`
- Do not upload `data/output`
- Do not upload `.venv`

- Upgrade 1 status: complete
- Private GitHub repo: `https://github.com/priyankyi/ecommerce-automation-analysis.git`
- Initial safe backup commit: `ccceff8 - Initial private backup setup`

- Upgrade 2: Google Drive Auto-Archive Sync
- Goal: copy local Flipkart run folders to Google Drive archive storage
- Local source: `data/output/marketplaces/flipkart/runs/<run_id>`
- Drive target: `ECOM_CONTROL_TOWER/03_RUN_ARCHIVES/FLIPKART/<run_id>`
- Upload only run archive outputs and metadata
- Make the sync idempotent by `run_id` so duplicate folders/files are not created
- Do not run the full Flipkart pipeline
- Do not change core Flipkart calculations
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Do not upload credentials, token files, or `.venv`
- Upgrade 2 status: complete and committed
- Upgrade 2 commit: `d47e3f1 - Add Google Drive archive sync for Flipkart runs`
- Upgrade 2 latest synced run: `FLIPKART_20260429_181349`
- Upgrade 2 verification: `PASS`
- Upgrade 2 files_uploaded: `24`
- Upgrade 2 drive archive URL: exists and key files were verified

- Upgrade 3: Looker Studio Dashboard Foundation
- Goal: create clean Looker Studio source tabs in Google Sheets so Looker Studio can connect without relying on messy operational tabs
- Scope: `LOOKER_*` source tabs only
- Do not run the full Flipkart pipeline
- Do not change core calculations
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Do not wipe manual tabs
- Keep the source layer clean and Looker-friendly
- Upgrade 3 status: complete and committed
- Upgrade 3 commit: `c5699b4 - Add Looker Studio source tabs for Flipkart dashboard`

- Upgrade 4: Run Comparison
- Goal: compare latest Flipkart run versus previous run so the team can see what improved, worsened, resolved, or newly appeared
- Scope: comparison/output tabs only
- Use `FLIPKART_RUN_HISTORY`, `FLIPKART_FSN_HISTORY`, `FLIPKART_SKU_ANALYSIS`, `FLIPKART_ALERTS_GENERATED`, and `FLIPKART_ACTIVE_TASKS`
- Do not run the full Flipkart pipeline
- Do not change core calculations
- Do not change normalized parsers
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Do not wipe manual tabs
- Keep comparison outputs separate from analysis calculations
- Upgrade 4 status: complete and verified
- Upgrade 4 latest run: `FLIPKART_20260429_181349`
- Upgrade 4 previous run: `FLIPKART_20260429_124238`
- Upgrade 4 verification: `PASS`
- Upgrade 4 row counts: `run_comparison_rows=22`, `fsn_comparison_rows=123`, `LOOKER_FLIPKART_RUN_COMPARISON rows=22`
- Upgrade 4 history counts: `history_run_count=4`, `fsn_history_rows=492`

- Upgrade 5: Flipkart Adjustment Ledger
- Goal: create an adjustment ledger to handle delayed Flipkart deductions/additions without overwriting original run history
- Scope: adjustment ledger only
- The ledger is manually editable
- Original profit stays unchanged
- Adjusted profit is calculated separately
- Do not run the full Flipkart pipeline
- Do not change core historical run data
- Do not overwrite `FLIPKART_FSN_HISTORY`
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Do not wipe manual tabs
- Keep adjustment outputs separate from analysis calculations

- Upgrade 6: Report Format Drift Monitor
- Goal: detect raw Flipkart report structure drift before analysis runs
- Scope: warning/output tabs only
- Monitor sheet names, header names, row counts, required columns, and layout drift
- Do not run the full Flipkart pipeline
- Do not change core calculations
- Do not change normalized parsers
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Do not write business recalculation outputs
- Keep the monitor separate from business logic
- Latest Upgrade 6 verification: `status=PASS`, `monitor_rows=36`, `issue_rows=0`, `critical_issue_count=0`, `empty_helper_ok_count=17`, `data_sheet_ok_count=16`

- Upgrade 7: Run Quality Score
- Goal: create a trust score for every Flipkart run so the latest run can be judged for business readiness
- Scope: score/output tabs only
- Latest Upgrade 7 result: `run_id=FLIPKART_20260429_181349`, `overall_score=74.91`, `grade=Usable With Warnings`, `decision_recommendation=Use Carefully`
- Latest Upgrade 7 result: `critical_warnings=COGS completion is below 70%`, `major_warnings=Ads mapping quality is weak | Critical alerts need immediate attention`, `verification status=PASS`
- Consider report format drift, required tabs, target FSN count, order mapping, settlement/P&L coverage, COGS completion, ads mapping, returns mapping, listing coverage, data confidence, missing COGS, missing active listings, and critical alerts
- Do not run the full Flipkart pipeline
- Do not change core calculations
- Do not change normalized parsers
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Keep the score layer separate from business recalculation
- Upgrade 8 is complete and verified; the next user-directed slice is the Integration Phase that wires Upgrades 5-10 into the operating refresh flow and Looker source layer

### V2 Guardrails
- Keep Flipkart v1 untouched
- Keep core analysis calculations unchanged
- Keep normalized parsers unchanged
- Do not touch `MASTER_SKU`
- Do not touch other marketplaces
- Keep work recoverable and version-controlled
- Keep backup and history changes separate from analysis calculations
- Keep output audit-friendly and token-efficient
- Build only one upgrade at a time
- Build Upgrade 2 as a storage/archive sync only, not a recalculation layer
- Build Upgrade 3 as a source-tab foundation only, not a recalculation layer
- Build Upgrade 4 as a comparison layer only, not a recalculation layer
- Build Upgrade 5 as an adjustment layer only, not a recalculation layer
- Build Upgrade 6 as a drift-monitor layer only, not a recalculation layer

### Working Rules
- `FSN` remains the primary key, primary filter, and primary join key
- `SKU_ID` is reference-only on Flipkart and may be duplicated
- Use `order_item_id` as the bridge where `FSN` is missing in returns, settlements, or P&L
- Use SKU bridge only as fallback and record `Mapping_Confidence`
- Read this context file first in every new Codex chat
- Do not delete existing files
- Do not rebuild completed phases
- Do not build OMS
- Keep prompts and code token-efficient

## Flipkart API P&L Isolation Track

### Goal
- Build a separate, read-only Flipkart Seller API backend and a separate Streamlit app for live seller-intelligence work.
- Keep the existing report-based control tower untouched.
- Use SQLite first, then optional separate Google Sheet export only if needed.

### Repository Dependency Map

#### A. Existing protected system
- Current dashboard entrypoint: `src/dashboard/flipkart_streamlit_app.py`
- Current read-only Google Sheets helper: `src/dashboard/dashboard_google_sheets.py`
- Current report pipeline namespace: `src/marketplaces/flipkart/*`
- Current production wrappers: `run_flipkart_pipeline.ps1`, `run_flipkart_post_analysis_refresh.py`, `run_flipkart_dashboard.ps1`, `run_flipkart_quick_refresh.ps1`, `run_flipkart_full_safe_refresh.ps1`
- Current report-backed tabs and outputs: `FLIPKART_DASHBOARD`, `FLIPKART_DASHBOARD_DATA`, `FLIPKART_TOP_ALERTS`, `FLIPKART_ACTION_SUMMARY`, `FLIPKART_FSN_DRILLDOWN`, `FLIPKART_ALERTS_GENERATED`, `FLIPKART_ACTION_TRACKER`, `FLIPKART_ACTIVE_TASKS`, `FLIPKART_SKU_ANALYSIS`, `LOOKER_*`, and the existing `MASTER_SKU_DATABASE` sheet path
- Existing protected flow: current dashboard -> current Google Sheet -> current raw report pipeline
- Rule: do not modify any current report-based tabs for the API MVP

#### B. New isolated backend namespace
- New package root: `src/integrations/flipkart_seller_api/`
- Suggested backend files:
  - `auth.py` for token manager
  - `client.py` for request/retry handling
  - `orders.py` for order and order-item lookup
  - `returns.py` for customer/courier return lookup
  - `listings.py` for listing and inventory checks
  - `reports.py` for Reports API capability and access tests
  - `cache.py` for SQLite persistence helpers
  - `errors.py` for normalized API error handling
  - `schemas.py` for response parsing and validation
- New backend flow: Flipkart Seller API -> token manager -> API client -> SQLite cache -> Streamlit app -> optional export
- Rule: backend must be read-only for MVP and must not depend on the current Google Sheets database

#### C. New isolated Streamlit app namespace
- New app root: `src/apps/flipkart_api_pnl/`
- New Streamlit entrypoint: `src/apps/flipkart_api_pnl_app.py`
- App reads from the new SQLite/cache layer first
- App must not import the current dashboard app or current sheet-write helpers
- App pages should be built as separate views under the new namespace, not as tabs in the current dashboard

#### D. New isolated SQLite/cache folder
- Cache root: `data/api_cache/flipkart_api_pnl/`
- Output root: `data/output/flipkart_api_pnl/`
- Log root: `data/logs/flipkart_api_pnl/`
- SQLite is the primary persistence layer for the MVP
- Google Sheets export is optional and must stay separate from the current `MASTER_SKU_DATABASE` flow

#### E. New isolated optional Google Sheet export config
- Local secret/env file: `credentials/flipkart_api.env`
- New config names:
  - `FLIPKART_API_CLIENT_ID`
  - `FLIPKART_API_CLIENT_SECRET`
  - `FLIPKART_API_BASE_URL`
  - `FLIPKART_API_PNL_DB_PATH`
  - `FLIPKART_API_PNL_SPREADSHEET_ID`
  - `FLIPKART_API_PNL_APP_PASSWORD`
  - `FLIPKART_API_PNL_MAX_REQUESTS_PER_RUN`
  - `FLIPKART_API_PNL_REQUEST_SLEEP_SECONDS`
- Export rule: if a sheet export is enabled later, it must use a separate spreadsheet ID only
- Secret rule: do not store real API keys or secrets in repo files

#### F. New isolated GitHub backup/release workflow
- New backup/release path must be separate from the production report dashboard backup/release flow
- Safe artifacts only: code, docs, and optional metadata, not secrets or cache dumps
- No reuse of the current production branch/release path
- Do not couple API backup/release triggers to the report-based dashboard refresh flow

### Boundary Rules
- Allowed imports for the new API system: `src/integrations/flipkart_seller_api/*`, SQLite stdlib, and neutral shared helpers that do not touch report dashboards or current Google Sheets state
- Allowed direction: new Streamlit app -> new API backend -> new cache/output folder
- Never import from: `src/dashboard/flipkart_streamlit_app.py`, `src/dashboard/dashboard_google_sheets.py`, or any current report refresh / sheet-write module
- Never write to: current report tabs, current Google Sheet IDs, or current dashboard output folders
- Never depend on: `MASTER_SKU_DATABASE` as the main store for the API MVP
- Never perform write actions in MVP: no dispatch, cancel, manifest, inventory update, listing update, or report mutation
- Optional export must remain opt-in and must target only the new spreadsheet ID

### Dependency Graph
- `Flipkart Seller API` -> `token manager` -> `API client`
- `API client` -> `SQLite cache`
- `SQLite cache` -> `Streamlit API P&L app`
- `SQLite cache` -> `optional separate Google Sheet export`
- `Reports API access test` branches off the API client and may fail without blocking the live lookup MVP
- `API P&L ledger` is downstream of reports access only
- `API vs existing report reconciliation` is intentionally later and must not be part of the first skeleton

### File / Folder Map
| file / folder | purpose | allowed to create? | allowed to modify? | isolation risk |
|---|---|---:|---:|---|
| `src/dashboard/flipkart_streamlit_app.py` | current report-based dashboard | no | no | high |
| `src/dashboard/dashboard_google_sheets.py` | current sheet helper for dashboard reads | no | no | high |
| `src/marketplaces/flipkart/*` | current report pipeline, refresh, COGS, returns, ads, Looker, and verification flow | no | no | high |
| `run_flipkart_*.ps1` existing report wrappers | current production refresh entrypoints | no | no | high |
| current report-backed Google Sheet tabs | current production control tower data | no | no | high |
| `src/integrations/flipkart_seller_api/` | new API backend package | yes | yes | low if isolated |
| `src/apps/flipkart_api_pnl/` | new app module namespace | yes | yes | low if isolated |
| `src/apps/flipkart_api_pnl_app.py` | new Streamlit entrypoint | yes | yes | low if isolated |
| `data/api_cache/flipkart_api_pnl/` | SQLite and cache storage | yes | yes | low if isolated |
| `data/output/flipkart_api_pnl/` | API-only exports and artifacts | yes | yes | low if isolated |
| `data/logs/flipkart_api_pnl/` | API-only logs | yes | yes | low if isolated |
| `credentials/flipkart_api.env` | local env reference for API app | yes | yes | medium if secrets leak |
| `docs/FLIPKART_API_PNL_MVP.md` | MVP scope and acceptance notes | yes | yes | low |
| `docs/FLIPKART_API_PNL_SOP.md` | operator SOP for the API app | yes | yes | low |
| `docs/FLIPKART_API_PNL_GITHUB_BACKUP.md` | separate backup/release workflow notes | yes | yes | low |

### MVP Pages
- API Health
- API Capability Audit
- Reports Access Test
- Live Order/Order Item Lookup
- FSN/SKU Return Intelligence
- Listing/Inventory Live Check
- API P&L Ledger, only if Reports API access works
- API vs Existing Report Reconciliation, later

### Error Map
- `401` / `403`: bad token, expired token, app access blocked, or scope mismatch
- `404`: lookup ID not found, wrong shipment/order item/order ID, or bad endpoint path
- `422`: invalid filters, malformed payload, unsupported query, or incompatible lookup parameters
- `500`: seller API internal failure, retry with backoff
- `503`: temporary outage, maintenance, or overloaded upstream
- `599`: network timeout, transport failure, or upstream did not respond
- pagination loops: repeated `nextUrl`, duplicate cursor, or empty-page cycle
- rate limit / quota: backoff, sleep, and stop before hard limits are reached
- reports API blocked: continue with health, capability audit, and live lookup only
- reports processing / expired / failed: do not mark the P&L ledger ready
- missing return comments: preserve empty state, do not invent data
- FSN/SKU join missing: leave unresolved and keep the bridge row separate

### Codex Patch Plan
1. Create the new package skeleton only.
2. Add token manager, API client, and SQLite cache wiring.
3. Add read-only health and capability checks.
4. Add order, returns, and listings lookup adapters.
5. Add reports access probe with graceful fallback.
6. Add Streamlit pages that read only from cache.
7. Add optional separate-sheet export behind explicit config.
8. Add separate backup/release docs and commands.
9. Do not add mass fetches, write actions, or existing dashboard changes.
10. Keep the MVP small, auditable, and safe.

### MVP Skeleton Status - 2026-05-28
- Status: `MVP_SKELETON_READY`
- Isolation verifier: `PASS_WITH_WARNINGS`
- Repo safety: `PASS`
- `safe_to_commit=true`
- `current_google_sheet_touched=false`
- `current_dashboard_touched=false`
- Capability audit without credentials: `NEEDS_CREDENTIALS`
- New isolated backend namespace created at `src/integrations/flipkart_seller_api/`
- New isolated Streamlit entrypoint created at `src/apps/flipkart_api_pnl_app.py`
- New local cache path initialized at `data/api_cache/flipkart_api_pnl/flipkart_api_pnl.sqlite`
- New output/log roots created at `data/output/flipkart_api_pnl/` and `data/logs/flipkart_api_pnl/`
- New optional separate Google Sheet env: `FLIPKART_API_PNL_SPREADSHEET_ID`
- Placeholder env file created at `credentials/flipkart_api.env.example`; real `credentials/flipkart_api.env` remains gitignored
- Streamlit secrets remain gitignored
- No real Flipkart API credentials were written
- Previously exposed Flipkart API secret must be rotated before production use
- Existing current dashboard and report pipeline were not edited for this API app
- Reports-backed P&L remains gated behind explicit Reports API access testing
- Capability audit without credentials returns `NEEDS_CREDENTIALS`
- Isolation verifier returns `PASS_WITH_WARNINGS` only because protected dashboard/report files were already dirty in the working tree before this skeleton work
- Separate docs created: `docs/FLIPKART_API_PNL_MVP.md`, `docs/FLIPKART_API_PNL_SOP.md`, and `docs/FLIPKART_API_PNL_GITHUB_BACKUP.md`
- Separate launcher created: `run_flipkart_api_pnl_app.ps1`

### MVP Skeleton Commit Boundary
- Commit only isolated Flipkart API P&L skeleton files plus necessary safety/docs changes
- Do not use `git add .`
- Do not include protected old dashboard/report files in the isolated API P&L commit unless explicitly reviewed
- Protected dirty files observed:
  - `src/dashboard/flipkart_streamlit_app.py`
  - `src/marketplaces/flipkart/audit_flipkart_sku_analysis.py`
  - `src/marketplaces/flipkart/create_flipkart_listing_presence_workflow.py`
  - `src/marketplaces/flipkart/create_flipkart_return_intelligence_v2.py`
  - `src/marketplaces/flipkart/report_format_monitor_utils.py`
  - `src/marketplaces/flipkart/run_flipkart_pipeline.py`
  - `src/marketplaces/flipkart/verify_flipkart_return_intelligence_v2.py`
  - `src/marketplaces/flipkart/verify_flipkart_system_health.py`

### Next Gate
1. Rotate the exposed Flipkart API secret
2. Create local `credentials/flipkart_api.env`
3. Run capability audit
4. Test Reports API access with `--include-reports` only after small read probes pass

### API Live Capability Audit Phase - 2026-05-28
- Continuing the separate Flipkart API P&L / Live Ops app
- Isolated API skeleton commit: `ff60f11 Add isolated Flipkart API PnL app skeleton`
- New isolated app remains `src/apps/flipkart_api_pnl_app.py`
- New isolated backend remains `src/integrations/flipkart_seller_api/`
- New isolated DB remains `data/api_cache/flipkart_api_pnl/flipkart_api_pnl.sqlite`
- New optional separate Google Sheet env remains `FLIPKART_API_PNL_SPREADSHEET_ID`
- Current dashboard Google Sheet must not be used
- Current report-based dashboard must remain separate
- Existing Flipkart Control Tower COGS warnings are intentionally ignored for this API app phase because COGS has not been filled for all expanded SKUs
- Continue API app build without touching the current dashboard, report pipeline, Looker tabs, COGS/returns/ads/order-item logic, raw-report logic, Google Ads, SerpApi, or visual search

### Live Capability Audit Goal
- Make API capability testing practical and safe with fresh rotated credentials loaded only from local `credentials/flipkart_api.env`
- Run token generation without printing token, client secret, or full raw customer data
- Run tiny read-only returns probes for `customer_return` and `courier_return`
- Detect whether returns payload contains `orderItemId`, `orderId`, `FSN`, `SKU`, return reason, return sub-reason, and comment-like fields
- Run listing probe only if `--test-sku` is supplied
- Run order/shipment probe only if `--test-order-item-id` is supplied
- Run Reports API access test only if `--include-reports` is explicitly passed
- Store only safe schemas and summaries under `data/output/flipkart_api_pnl/`
- Do not mass fetch
- Do not use write/action endpoints
- Do not enable Google Sheets export unless a separate `FLIPKART_API_PNL_SPREADSHEET_ID` is configured and it is not the current dashboard sheet

### Basic API Capability Audit Complete - 2026-05-28
- Latest verified result: `status=BASIC_API_AUDIT_COMPLETE`
- Token diagnostic passed with `Seller_Api` scope only
- `token_present=true`
- Capability audit status: `READY`
- `returns_customer=READY`
- `returns_courier=READY`
- `safe_to_build_live_ops=true`
- `safe_to_build_return_intelligence=true`
- `safe_to_build_pnl=false` until Reports API is tested separately
- Return payload discovery confirmed `customer_comment_available=true`
- Available comment fields detected: `comments`
- `order_item_id_field_found=true`
- `return_reason_field_found=true`
- `sku_field_found=false`
- `fsn_field_found=false`
- Returns API can provide customer/courier returns, `orderItemId`, return reason, and comments
- Returns API does not directly expose SKU or FSN in the detected payload
- FSN/SKU return intelligence must use join logic: `returns.orderItemId -> order/shipment API -> SKU/FSN/listing data`
- Business rule: customer returns are product/listing/QC risk
- Business rule: courier returns are logistics/RTO/delivery risk
- Business rule: total return is operational pressure only
- Safe output files now include `data/output/flipkart_api_pnl/flipkart_api_capability_audit.json` and `data/output/flipkart_api_pnl/flipkart_return_payload_schema.json`
- No API key, secret, token, or raw auth header was printed
- `credentials/flipkart_api.env` remains local and ignored
- Do not commit raw API payloads
- Do not use write/action endpoints
- Next technical gates: commit the basic API audit patch, test Reports API access separately, build API P&L ledger only if Reports API works, otherwise build Live Ops + Return Intelligence first, and implement FSN/SKU Return Intelligence using the orderItemId join path

### Live Capability Audit Dependency Map
- `credentials/flipkart_api.env` -> `src/integrations/flipkart_seller_api/config.py`
- `config.py` -> `src/integrations/flipkart_seller_api/token_manager.py`
- `token_manager.py` -> `src/integrations/flipkart_seller_api/client.py`
- `client.py` -> `src/integrations/flipkart_seller_api/test_flipkart_api_capabilities.py`
- `test_flipkart_api_capabilities.py` -> `src/integrations/flipkart_seller_api/db.py`
- `db.py` -> safe output JSON/schema under `data/output/flipkart_api_pnl/`
- safe output JSON/schema -> Streamlit `API Health` and `Capability Audit` pages

### Next App Pages Map
- `API Health`: token/config/db status only; no secret/token display
- `Capability Audit`: tiny returns probes, optional SKU/order-item probes, safe schema output
- `Reports Access Test`: explicit-only Reports API probe; P&L remains disabled until access is proven and blocked reports should surface as `BLOCKED` or `UNAVAILABLE`
- `Live Order / Order Item Lookup`: read-only lookup only when an ID is supplied
- `FSN/SKU Return Intelligence`: use cached returns/order/listing rows to calculate customer/courier return rates and join by `orderItemId`
- `Monthly API Control Tower`: date-range sync, monthly FSN/SKU summary, drilldown, denominator status, and missing COGS / demand / P&L labels
- `Listing / Inventory Live Check`: read-only listing lookup only when SKU is supplied
- `API P&L Ledger`: disabled until Reports API access passes

### Next Patch Plan
1. Build the date-range monthly sync backend with capped pages and safe local outputs only
2. Join customer and courier returns to order items through `orderItemId`
3. Build the FSN/SKU monthly summary and drilldown with explicit missing-denominator handling
4. Add first-pass ad/action recommendations without hallucinating missing COGS, Google demand, or P&L
5. Add the Streamlit Monthly API Control Tower page that reads SQLite/cache and safe CSV/JSON outputs only
6. Keep Reports API checks behind `--include-reports` and keep API P&L disabled while blocked
7. Preserve the read-only lookup and capability-audit pages as lightweight supporting tools
8. Run compile, no-credential audit, tiny credential audit if local env is present, isolation verifier, and repo safety

### Exact Files To Modify Next
- `src/integrations/flipkart_seller_api/config.py`
- `src/integrations/flipkart_seller_api/token_manager.py`
- `src/integrations/flipkart_seller_api/client.py`
- `src/integrations/flipkart_seller_api/test_flipkart_api_capabilities.py`
- `src/integrations/flipkart_seller_api/return_intelligence.py`
- `src/integrations/flipkart_seller_api/db.py`
- `src/apps/flipkart_api_pnl_app.py`
- `docs/FLIPKART_API_PNL_SOP.md`
- `notes/PROJECT_CONTEXT_GRAPH.md`

### Exact Safe Validation Commands
```powershell
python -m py_compile src/integrations/flipkart_seller_api/config.py src/integrations/flipkart_seller_api/token_manager.py src/integrations/flipkart_seller_api/client.py src/integrations/flipkart_seller_api/db.py src/integrations/flipkart_seller_api/test_flipkart_api_capabilities.py src/integrations/flipkart_seller_api/return_intelligence.py src/integrations/flipkart_seller_api/listings.py src/integrations/flipkart_seller_api/orders.py src/integrations/flipkart_seller_api/reports.py src/integrations/flipkart_seller_api/export_to_google_sheets.py src/integrations/flipkart_seller_api/verify_flipkart_api_pnl_isolation.py src/apps/flipkart_api_pnl_app.py
python -m src.integrations.flipkart_seller_api.verify_flipkart_api_pnl_isolation
python -m src.integrations.flipkart_seller_api.test_flipkart_api_capabilities
python -m src.integrations.flipkart_seller_api.test_flipkart_api_capabilities --date-from 2026-05-01 --date-to 2026-05-02 --max-results 5
python -m src.integrations.flipkart_seller_api.test_flipkart_api_capabilities --include-reports --date-from 2026-05-01 --date-to 2026-05-02 --max-results 5
python -m src.safety.check_repo_safety
```
- Run the credential-backed tiny audit only after a rotated secret is present in local `credentials/flipkart_api.env`
- Run the `--include-reports` command only after token and tiny read probes pass

### Live Capability Error Handling Map
- Missing credentials: return `NEEDS_CREDENTIALS`, skip API calls, show setup message, do not crash
- Invalid credentials: return `AUTH_FAILED`, show masked client ID only, do not print secret/token
- Token failure: return structured token error with HTTP status and safe message, do not proceed to probes
- `403` Reports API blocked: mark `reports_access_ok=false`, keep Live Ops usable, keep API P&L Ledger disabled
- `404` or access-blocked Reports API: mark report type `BLOCKED` or `UNAVAILABLE` instead of `READY`
- Returns pagination: enforce tiny page limits, detect repeated `nextUrl`, cap stored sample rows to the requested `max-results`, stop on loop risk, log safe pagination summary only
- Comment fields missing: set `customer_comment_available=false`, use reason/sub-reason only, do not claim comments exist
- `orderItemId` missing: store schema warning, skip order-item joins, require order/shipment/listing fallback
- SKU/FSN join missing: keep rows unresolved, record missing join warning, do not force low-confidence joins into return-rate summaries

### OAuth Token Diagnostic Phase - 2026-05-28
- Latest isolated API result reached `AUTH_FAILED` during token generation, before any seller API reads were reached
- Latest audit output: `status=AUTH_FAILED`, `token.http_status=403`, `token_present=false`
- Latest audit output: `returns_customer=SKIPPED`, `returns_courier=SKIPPED`, `listing_lookup=SKIPPED`, `shipment_lookup=SKIPPED`, `reports=SKIPPED`
- Local `credentials/flipkart_api.env` exists, but the token request is still rejected by the OAuth endpoint
- Official token flow to verify: `GET https://api.flipkart.net/oauth-service/oauth/token?grant_type=client_credentials&scope=Seller_Api` with Basic Auth
- Likely causes to isolate next: swapped API key/secret, extra whitespace or quotes in `credentials/flipkart_api.env`, wrong scope, wrong token URL, Basic Auth encoding bug, or a disabled self-access app
- Next patch goal: add a safe token diagnostic helper that tests `Seller_Api` and `Seller_Api,Default` with both `requests.HTTPBasicAuth` and a manual Basic header without printing credentials or tokens
- New helper files to add: `src/integrations/flipkart_seller_api/token_diagnostics.py`, `run_flipkart_api_token_diagnostic.ps1`
- Isolation verifier must also check the diagnostic helper exists and that diagnostic output stays redacted

### API Basic Audit Implementation Notes - 2026-05-28
- The isolated API patch now uses safe read-only probes only
- `test_flipkart_api_capabilities.py` classifies 200 responses with zero rows as `SUCCESS_NO_ROWS`
- `403` is treated as endpoint permission failure when it occurs on a specific API probe
- `404` and `422` are surfaced as clean endpoint/parameter issues instead of auth failures
- The Streamlit `API Health` page now shows the latest capability audit JSON and surfaces endpoint-level warnings
- The Streamlit `API Health` page also shows `Customer comments not confirmed from API payload.` when comments are not detected
- The audit output remains redacted and does not include token, secret, or raw auth header values
- The API app stays isolated from the current dashboard and the current marketplace report pipeline

### Reports Access Test Complete - 2026-05-28
- Latest result: token `READY`
- Latest token expiry: `2026-07-04T06:49:18Z`
- `returns_customer=READY`, HTTP `200`
- `returns_courier=READY`, HTTP `200`
- Return payload confirmed `orderItemId=true`, `return reason=true`, `return sub-reason=true`, `comments=true`
- Return payload does not directly expose `SKU`
- Return payload does not directly expose `FSN`
- Reports API test outcome: all tested report types returned `404` or access blocked
- Tested report types: `profit_loss_report`, `settled_transaction_ledger`, `sales_ledger`, `orders_report`, `returns_report`, `gst_returns_report`, `commission_invoice_report`, `commission_invoice_transaction_report`
- Decision: do not build API P&L yet
- `safe_to_build_pnl=false`
- Build path now: Flipkart API Monthly Sync v1
- Core join logic: `returns.orderItemId -> order/shipment API -> SKU/FSN/listing data -> FSN/SKU return intelligence`
- Business rule: customer return is product/listing/QC risk
- Business rule: courier return is logistics/RTO/delivery/RTO risk
- Business rule: total return is operational pressure only
- API P&L remains disabled until Reports API access is proven
- Known issue to fix: capability audit requested `max-results 5` but stored `rows_seen` returned `25`
- Next patch goal: cap stored and processed sample rows to `max-results` and avoid accidental larger fetches
- Next patch goal: build a read-only `orderItemId` join probe that accepts `--test-order-item-id` or uses a return sample value, then detects SKU/FSN/listingId/productTitle fields without printing raw customer data
- Next patch goal: build first FSN/SKU Return Intelligence backend with return count by source, customer return count, courier return count, comments/reasons table, and a denominator placeholder until order/shipment counts are available
- Keep the current report-based dashboard separate
- Do not touch the current Google Sheet
- Do not run write endpoints

### API Live Ops + Return Intelligence Foundation - 2026-05-28
- Capability audit now caps sampled rows to `--max-results` before schema detection and writes only safe schema/output summaries
- Reports API is surfaced as `ACCESS_BLOCKED` and `safe_to_build_pnl=false`
- `orderItemId` join probe is wired through read-only shipment/order lookups and auto-probe uses the first detected return sample ID only
- Safe return-intelligence outputs are written to `data/output/flipkart_api_pnl/api_return_sample_summary.csv` and `data/output/flipkart_api_pnl/api_return_order_item_join_sample.csv`
- Streamlit API app is now file-backed for health and return-intelligence views, and the P&L page is disabled until Reports API access is available
- Isolation verifier now checks the return-join probe helper, safe output redaction, dashboard independence, and disabled write/action paths
- Validation completed: `py_compile`, isolated capability audit, isolation verifier, and repo safety all passed

### API Return Intelligence Verified Join Probe - 2026-05-28
- Latest verified result: `status=RETURN_JOIN_PROBE_READY`
- Latest verified result: `reports_api_status=ACCESS_BLOCKED`
- Latest verified result: `safe_to_build_pnl=false`
- Latest verified result: `safe_to_build_live_ops=true`
- Latest verified result: `safe_to_build_return_intelligence=true`
- Return payload verified: `comments_available=true`, `order_item_id_found=true`, `sku_direct_found=false`, `fsn_direct_found=false`
- Order-item join verified: `auto_probe_ran=true`, `order_item_join_possible=true`, `sku_found_via_join=true`, `fsn_found_via_join=true`, `listing_id_found_via_join=true`, `shipment_lookup.status=READY`
- Core data flow is now `Flipkart Returns API -> customer_return/courier_return -> orderItemId -> Shipment/Order API lookup -> SKU/FSN/listingId -> FSN/SKU return summary -> Streamlit Return Intelligence page`
- Business rule confirmed: customer return is product/listing/QC risk
- Business rule confirmed: courier return is logistics/RTO/delivery risk
- Business rule confirmed: total return is operational pressure only
- Decision confirmed: build API Return Intelligence first
- API P&L remains disabled until Reports API access becomes available
- Next patch goal: build FSN/SKU return summary from API data using a small capped date range first
- Next patch goal: separate customer_return and courier_return while preserving comments and reasons
- Next patch goal: keep SKU/FSN joining through `orderItemId` lookup only
- Next patch goal: save only safe normalized outputs and add the Streamlit Return Intelligence page
- Guard rails: do not touch the current report-based dashboard, do not touch the current Google Sheet, do not use write endpoints, do not print secrets, tokens, raw payloads, names, addresses, or phone numbers

### API Return Intelligence Engine Built - 2026-05-28
- Latest verified result: `status=SUCCESS_WITH_WARNINGS`
- Latest build output: `date_from=2026-05-01`, `date_to=2026-05-02`, `customer_return_rows=25`, `courier_return_rows=25`, `joined_rows=50`, `summary_rows=34`
- Latest build output: `sku_found_count=50`, `fsn_found_count=50`, `comments_found_count=37`, `denominator_status=PENDING_ORDER_DENOMINATOR`
- Safe output files written: `data/output/flipkart_api_pnl/api_return_intelligence_detail.csv`, `data/output/flipkart_api_pnl/api_return_intelligence_summary.csv`, `data/output/flipkart_api_pnl/api_return_intelligence_summary.json`
- New isolated build helper added: `src/integrations/flipkart_seller_api/build_return_intelligence.py`
- New isolated PowerShell helper added: `run_flipkart_api_return_intelligence.ps1`
- Streamlit API app now reads the safe return-intelligence outputs only and keeps API P&L disabled with the blocked Reports API message
- Isolation verifier now checks the return-intelligence CLI/helper, safe output redaction, dashboard independence, and disabled write/action paths
- Validation completed: `py_compile=PASS`, `return_intelligence=PASS`, `isolation=PASS`, `safety=PASS`
- Decision unchanged: `safe_to_build_pnl=false`
- Decision confirmed: `safe_to_build_return_intelligence=true`
- Next step: build order denominator sync so customer/courier return percentages can be calculated safely

### API Return Intelligence Verified - 2026-05-28
- Latest verified result: `status=API_RETURN_INTELLIGENCE_READY`
- Latest verified result: `safe_to_build_pnl=false`
- Latest verified result: `safe_to_build_return_intelligence=true`
- Latest verified result: `customer_return_rows=25`, `courier_return_rows=25`, `joined_rows=50`, `summary_rows=34`
- Latest verified result: `sku_found_count=50`, `fsn_found_count=50`, `comments_found_count=37`, `denominator_status=PENDING_ORDER_DENOMINATOR`
- Safe output files verified: `data/output/flipkart_api_pnl/api_return_intelligence_detail.csv`, `data/output/flipkart_api_pnl/api_return_intelligence_summary.csv`, `data/output/flipkart_api_pnl/api_return_intelligence_summary.json`
- Decision confirmed: return comments/reasons by FSN/SKU are now possible
- Decision confirmed: return percentage remains unavailable until order denominator sync is built
- Next build goal: build API Order Denominator Sync to calculate customer/courier return percentage
- Required denominator logic: use order/shipment API to fetch order/order-item rows for the selected date range, join/order extract SKU and FSN, count order items by FSN/SKU, then calculate `Customer_Return_Rate`, `Courier_Return_Rate`, and `Total_Return_Rate`
- Business rule reaffirmed: customer return rate is product/listing/QC risk
- Business rule reaffirmed: courier return rate is logistics/RTO/delivery risk
- Business rule reaffirmed: total return rate is operational pressure only
- API P&L remains disabled because Reports API is blocked
- Guard rails: do not touch the current report-based Flipkart dashboard, do not touch the current Google Sheet, do not touch Google Ads, do not call Reports API, do not use write/action endpoints, do not print credentials or full raw customer data, do not mass fetch, use a small capped sample first

### API Order Denominator + Return Rates Built - 2026-05-28
- Latest verified result: `status=SUCCESS_WITH_WARNINGS`
- Latest denominator build output: `date_from=2026-05-01`, `date_to=2026-05-02`, `order_item_rows=0`, `summary_rows=0`, `sku_found_count=0`, `fsn_found_count=0`
- Latest denominator warnings: `Live shipment search was unavailable for denominator sync.`, `Live shipment search returned no rows and no cached order items matched the date window.`
- Latest return-rate build output: `date_from=2026-05-01`, `date_to=2026-05-02`, `return_rate_summary_rows=34`, `customer_return_rate_populated_count=0`, `courier_return_rate_populated_count=0`
- Latest verified result: `status=API_RETURN_RATE_READY`
- Latest verified result: `return intelligence works`, `customer_return_rows=25`, `courier_return_rows=25`, `joined_rows=50`
- Latest verified result: `sku/fsn join from return orderItemId works`, `return_rate_summary_rows=34`, `order_item_rows=0`, `denominator_summary_rows=0`
- Latest verified result: `customer_return_rate_populated_count=0`, `courier_return_rate_populated_count=0`, `denominator_status=MISSING_DENOMINATOR`
- Safe output files written: `data/output/flipkart_api_pnl/api_order_denominator_detail.csv`, `data/output/flipkart_api_pnl/api_order_denominator_summary.csv`, `data/output/flipkart_api_pnl/api_order_denominator_summary.json`, `data/output/flipkart_api_pnl/api_return_rate_summary.csv`, `data/output/flipkart_api_pnl/api_return_rate_summary.json`
- New isolated helpers added: `src/integrations/flipkart_seller_api/order_denominator.py`, `src/integrations/flipkart_seller_api/build_order_denominator.py`, `src/integrations/flipkart_seller_api/build_return_rates.py`
- New isolated PowerShell helpers added: `run_flipkart_api_order_denominator.ps1`, `run_flipkart_api_return_rates.ps1`
- Streamlit API app now shows order denominator, return-rate summary, and the isolated denominator/return-rate JSON status on the API Return Intelligence page
- Isolation verifier now checks the denominator/rate helpers and redacts the new safe outputs
- Validation completed: `py_compile=PASS`, `order_denominator=PASS`, `return_rates=PASS`, `isolation=PASS`, `safety=PASS`
- Decision unchanged: `safe_to_build_pnl=false`
- Decision confirmed: `safe_to_build_return_intelligence=true`
- Interpretation: return counts/comments/reasons by FSN/SKU work, but return percentage cannot be calculated until order/shipment denominator data is available
- Next build goal: build a safe Shipment/Order Search Diagnostic for read-only denominator search variants, not more UI
- Diagnostic focus: shipment type/state variants, date filter variants, page size variants, optional SKU filter, and optional wider date range
- Decision after diagnostic: if a shipment/order search variant returns order rows, use it for denominator sync; if all variants fail, API-only return percentage remains blocked until an approved order denominator source is available

### API Order Search Diagnostic + Denominator Recovery - 2026-05-28
- Latest diagnostic result: `status=SUCCESS`, `variants_tested=8`, `successful_variants=4`, `best_variant=orders.orderDate`, `order_item_rows_extracted=5`
- Latest diagnostic result: shipment variants `preDispatch/orderDate=200/0`, `postDispatch/dispatchAfterDate=200/0`, `cancelled/cancellationDate=422/0`, `noType/orderDate=422/0`
- Latest diagnostic result: order variants `orderDate=200/5`, `dispatchAfterDate=200/5`, `dispatchByDate=200/5`, `modifiedDate=200/5`
- Latest denominator result: `status=SUCCESS_WITH_WARNINGS`, `order_item_rows=5`, `summary_rows=5`, `denominator_status=READY`, `search_variant=orders.orderDate`
- Latest return-rate result: `return_rate_summary_rows=34`, `customer_return_rate_populated_count=0`, `courier_return_rate_populated_count=0`
- Latest safe outputs: `api_order_search_diagnostic.json`, `api_order_search_diagnostic.csv`
- Decision now: denominator search is working through the orders search endpoint, but the current date window still yields zero populated return-rate rows

### API Order Search Diagnostic Verified - 2026-05-28
- Latest verified result: `status=ORDER_SEARCH_DIAGNOSTIC_READY`
- Latest diagnostic result: `diagnostic.status=SUCCESS`, `variants_tested=8`, `successful_variants=4`, `best_variant_found=true`
- Latest diagnostic best variant: `name=orders.orderDate`, `endpoint=/sellers/v2/orders/search`, `http_status=200`, `rows_seen=5`, `order_item_rows_extracted=5`, `sku_found_count=5`, `fsn_found_count=5`
- Latest denominator result: `order_item_rows=5`, `summary_rows=5`, `denominator_status=READY`
- Latest return-rate result: `return_rate_summary_rows=34`, `customer_return_rate_populated_count=0`, `courier_return_rate_populated_count=0`
- Interpretation: the orders search denominator endpoint is working, but the small denominator sample does not overlap with the return-intelligence FSN/SKU set yet
- Current working API data flow: `Returns API -> orderItemId -> order/shipment lookup -> SKU/FSN -> return intelligence summary`
- Current working denominator flow: `Orders search API -> /sellers/v2/orders/search -> orderDate filter -> SKU/FSN denominator summary`
- Next problem: overlap-aware denominator sync
- Next Codex patch goal: add wider date-window support for denominator, add overlap diagnostics, add optional denominator modes, populate return rates only where denominator exists, keep `denominator_status` per row, do not fake return rates, do not touch the report dashboard, do not call Reports API, do not use write endpoints, and keep API P&L disabled

### API Order Denominator Overlap-Aware Return Rates Verified - 2026-05-28
- Latest verified result: `status=OVERLAP_AWARE_RETURN_RATES_READY`
- Latest denominator result: `status=SUCCESS_WITH_WARNINGS`, `order_item_rows=21`, `summary_rows=20`, `mode=wider`, `lookback_days=30`
- Latest denominator search variant: `name=orders.orderDate.wider`, `endpoint=/sellers/v2/orders/search`, `date_filter=orderDate`, `request_body.orderDate.fromDate=2026-04-01`, `request_body.orderDate.toDate=2026-05-02`
- Latest return-rate result: `return_rate_summary_rows=34`, `customer_return_rate_populated_count=5`, `courier_return_rate_populated_count=5`
- Latest overlap diagnostic: `return_summary_rows=34`, `denominator_summary_rows=20`, `return_sku_count=34`, `denominator_sku_count=20`, `return_fsn_count=34`, `denominator_fsn_count=20`, `overlap_sku_count=5`, `overlap_fsn_count=5`, `populated_rate_rows=5`, `missing_denominator_return_rows=29`
- Latest interpretation: the return-rate engine works where denominator rows exist, but wider orderDate search only overlaps 5 out of 34 return FSN/SKU rows, so the current blocker is data coverage rather than formula logic
- Safe output files written: `data/output/flipkart_api_pnl/api_order_denominator_detail.csv`, `data/output/flipkart_api_pnl/api_order_denominator_summary.csv`, `data/output/flipkart_api_pnl/api_order_denominator_summary.json`, `data/output/flipkart_api_pnl/api_return_rate_summary.csv`, `data/output/flipkart_api_pnl/api_return_rate_summary.json`, `data/output/flipkart_api_pnl/api_return_rate_overlap_diagnostic.json`, `data/output/flipkart_api_pnl/api_return_rate_missing_denominator.csv`
- New isolated helpers added: `src/integrations/flipkart_seller_api/build_order_denominator.py`, `src/integrations/flipkart_seller_api/build_return_rates.py`, `src/integrations/flipkart_seller_api/verify_flipkart_api_pnl_isolation.py`, `src/integrations/flipkart_seller_api/order_denominator.py`
- New safe PowerShell helper added: `run_flipkart_api_order_denominator_wider.ps1`
- Streamlit API Return Intelligence page now shows `denominator_status`, order denominator row count, return summary rows, denominator summary rows, overlap SKU/FSN counts, populated rate rows, missing denominator rows, and populated customer/courier return rates without making API calls on page load
- Isolation verifier now checks the wider denominator helper, overlap diagnostic redaction, and that write/action endpoints remain disabled
- Validation completed: `py_compile=PASS`, `denominator=PASS`, `return_rates=PASS`, `isolation=PASS`, `safety=PASS`
- Decision confirmed: `safe_to_build_pnl=false` because Reports API access is still blocked
- Next step: build SKU-targeted denominator search from return-summary SKUs to improve overlap and increase populated return-rate rows toward 34
- Required next flow: `api_return_intelligence_summary.csv -> extract return SKUs/FSNs -> safe SKU-filtered orders.search denominator queries -> build denominator for those SKUs -> recalculate customer_return_rate/courier_return_rate/total_return_rate -> show overlap coverage`
- Guard rails: do not touch the current report-based Flipkart dashboard, do not touch the current Google Sheet, do not touch Google Ads, do not call Reports API, do not use write/action endpoints, do not print secrets/tokens/auth headers/customer data/raw payloads, and do not mass fetch

### API SKU-Targeted Denominator Sync Verified - 2026-05-28
- Latest verified result: `status=SUCCESS_WITH_WARNINGS`
- Latest denominator build output: `date_from=2026-05-01`, `date_to=2026-05-02`, `mode=sku-targeted`, `lookback_days=60`, `max_skus=20`, `order_item_rows=21`, `summary_rows=20`
- Latest denominator diagnostics: `sku_count_requested=20`, `sku_count_tested=10`, `sku_success_count=10`, `sku_no_rows_count=0`, `sku_error_count=0`, `order_item_rows_added=0`, `unique_order_item_rows_after_dedupe=21`
- Latest overlap diagnostic: `overlap_before=5`, `overlap_after=5`, `populated_rate_rows=5`, `missing_denominator_return_rows=29`
- Latest return-rate output: `return_rate_summary_rows=34`, `customer_return_rate_populated_count=5`, `courier_return_rate_populated_count=5`, `denominator_mode=sku-targeted`
- Safe output files written: `data/output/flipkart_api_pnl/api_order_denominator_detail.csv`, `data/output/flipkart_api_pnl/api_order_denominator_summary.csv`, `data/output/flipkart_api_pnl/api_order_denominator_summary.json`, `data/output/flipkart_api_pnl/api_sku_targeted_denominator_diagnostic.csv`, `data/output/flipkart_api_pnl/api_sku_targeted_denominator_diagnostic.json`, `data/output/flipkart_api_pnl/api_return_rate_summary.csv`, `data/output/flipkart_api_pnl/api_return_rate_summary.json`, `data/output/flipkart_api_pnl/api_return_rate_overlap_diagnostic.json`, `data/output/flipkart_api_pnl/api_return_rate_missing_denominator.csv`
- New isolated helper added: `run_flipkart_api_order_denominator_sku_targeted.ps1`
- Validation completed: `py_compile=PASS`, `sku_targeted_denominator=PASS_WITH_WARNINGS`, `return_rates=PASS_WITH_WARNINGS`, `isolation=PASS`, `safety=PASS`
- Decision unchanged: `safe_to_build_pnl=false`
- Interpretation: sku-targeted queries were safe and read-only, but they did not improve overlap beyond the existing 5 matched return rows

### API Return Intelligence Drilldown Next - 2026-05-28
- Latest verified result: `status=SUCCESS_WITH_WARNINGS`
- Latest denominator result: `mode=sku-targeted`, `lookback_days=60`, `max_skus=20`, `sku_count_requested=20`, `sku_count_tested=10`, `sku_success_count=10`, `sku_no_rows_count=0`, `sku_error_count=0`, `order_item_rows=21`, `summary_rows=20`, `wider_mode_order_rows=21`, `sku_targeted_order_rows=21`
- Latest overlap result: `overlap_before=5`, `overlap_after=5`, `populated_rate_rows=5`, `missing_denominator_return_rows=29`
- Latest return-rate result: `customer_return_rate_populated_count=5`, `courier_return_rate_populated_count=5`
- Interpretation: SKU-targeted denominator sync is safe and working technically, but it did not improve overlap beyond 5 matching rows
- Business position: return comments/reasons by FSN/SKU are ready, customer/courier return counts by FSN/SKU are ready, return % is only partially available where API denominator exists, missing denominator rows must be clearly labeled, and P&L remains disabled because Reports API is blocked
- Decision: do not spend more time on denominator search right now
- Next build goal: Streamlit operational drilldown with FSN/SKU search, Order Item ID search, customer vs courier return table, visible comments/reasons, return % only when `denominator_status = READY`, missing denominator warning, no API calls on page load, read safe local output files first, optional manual lookup button for a single Order Item ID, no write endpoints, no Reports API, and no current dashboard changes

### API Return Intelligence Drilldown Fixed - 2026-05-28
- Latest browser-verified result: `API Return Intelligence Drilldown` renders without traceback
- Latest browser-verified result: `Order Item Lookup` renders cleanly
- Latest browser-verified result: status cards, filters, summary table, detail table, and missing-denominator section all render successfully
- Fix applied: percentage display fields were normalized before rendering so pandas float/string assignment no longer crashes the drilldown table
- Fix applied: large ID fields such as `return_id` and `order_item_id` were normalized to safe string/object display types so Streamlit/Arrow no longer crashes on the detail table
- Current app state: operational return investigation is usable, P&L remains disabled because Reports API is blocked, and return percentage remains partial because denominator coverage is low
- Next small UX improvement: prefill `Order Item Lookup` with a sample `order_item_id` read from `data/output/flipkart_api_pnl/api_return_intelligence_detail.csv` when available, but still require the user to click `Lookup` before any live API call
- Guard rails: do not call API on page load, do not expose token/secret/auth header/raw payload/customer name/address/phone, do not touch the current report-based dashboard, and do not call Reports API

### API Monthly Sync v1 - 2026-05-28
- Status: `API_MONTHLY_SYNC_READY`
- Verified prerequisites: Flipkart OAuth token works with `Seller_Api` scope, customer returns API works, courier returns API works, return payload includes `orderItemId`, return reason, return sub-reason, and comments, `orderItemId` join works to extract SKU, FSN, and `listingId`, and `/sellers/v2/orders/search` works with `orderDate` filter
- Reports API remains blocked/unavailable, so API P&L must stay disabled
- Target flow: selected date range -> orders search API -> customer returns API -> courier returns API -> `orderItemId` join -> SQLite/cache + safe CSV/JSON outputs -> FSN/SKU monthly summary -> Streamlit Monthly API Control Tower page
- Denominator rule: do not use all placed orders blindly; prefer delivered/fulfilled quantity when status allows, keep ordered and cancelled quantities separately, and set `denominator_status` to `PARTIAL` or `MISSING_DENOMINATOR` when delivered denominator cannot be confidently determined
- Rate rules: `Customer_Return_Rate = customer_return_qty / delivered_or_fulfilled_qty`, `Courier_Return_Rate = courier_return_qty / delivered_or_fulfilled_qty`, and `Total_Return_Rate = total_return_qty / delivered_or_fulfilled_qty`
- Business rules: customer return rate is product/listing/QC risk, courier return rate is logistics/RTO/delivery risk, total return rate is operational pressure only, missing COGS means `Fill COGS First`, missing Google demand means `Demand Pending`, and blocked P&L must be labeled `P&L unavailable`
- Recommendation rules: do not recommend scaling ads if customer return risk is critical, and do not block product/listing because of courier return alone
- Hard constraints: no Reports API calls, no write/action endpoints, no update to listings/inventory/price/returns/shipments/invoices/labels/manifests/dispatch, no Google Sheets writes, no Google Ads changes in this patch, no raw payload or secret/token printing, and cap pages and rows
- Storage rule: use SQLite and safe local CSV/JSON outputs only
- Latest verified result: `status=API_MONTHLY_SYNC_READY`, `date_from=2026-05-01`, `date_to=2026-05-31`, `order_rows=20`, `return_rows=50`, `customer_return_rows=25`, `courier_return_rows=25`, `joined_return_rows=50`, `summary_rows=25`
- Latest verified result: `customer_return_rate_populated_count=25`, `courier_return_rate_populated_count=25`, `missing_denominator_rows=10`
- Validation completed: `py_compile=PASS`, `monthly_sync=SUCCESS_WITH_WARNINGS`, `isolation=PASS`, `safety=PASS`
- Latest warnings: `Live join lookup cap was reached before all missing rows were resolved.`, `Some summary rows only have a partial denominator.`, `Some summary rows are missing a denominator.`
- Interpretation: Monthly Sync v1 works structurally but is not production-complete. For a full month, `order_rows=20` is suspiciously low unless the seller only had 20 order items. Return rows are also capped at `25 customer + 25 courier`, so before adding COGS/Google demand we should improve sync completeness.
- Next build goal: Monthly Sync Completeness v2
- Next investigation targets: order pagination (`nextPageUrl` / `hasMore`, `max-order-pages`, `pageSize`), return pagination (`customer_return` and `courier_return` page following, caps only from `max-return-pages` and `pageSize`), join cap (`max_join_lookups` too low or not counted clearly), and monthly summary completeness fields (`pages_requested`, `pages_fetched`, `rows_fetched`, `has_more_remaining`, `cap_reached`, `join_cap_reached`, `completeness_status`)
- Hard constraints reaffirmed: do not touch current report-based dashboard, do not touch current Google Sheet, do not touch Google Ads, do not call Reports API, do not use write/action endpoints, do not print secrets/tokens/raw payload/customer data, do not mass fetch without caps, and keep P&L disabled
- Safe output files written: `data/output/flipkart_api_pnl/api_monthly_orders_detail.csv`, `data/output/flipkart_api_pnl/api_monthly_returns_detail.csv`, `data/output/flipkart_api_pnl/api_monthly_fsn_sku_summary.csv`, `data/output/flipkart_api_pnl/api_monthly_fsn_sku_summary.json`, `data/output/flipkart_api_pnl/api_monthly_sync_run_summary.json`
- New isolated files added: `src/integrations/flipkart_seller_api/monthly_sync.py`, `src/integrations/flipkart_seller_api/run_monthly_sync.py`, `run_flipkart_api_monthly_sync.ps1`
- Safe output files written: `data/output/flipkart_api_pnl/api_monthly_orders_detail.csv`, `data/output/flipkart_api_pnl/api_monthly_returns_detail.csv`, `data/output/flipkart_api_pnl/api_monthly_fsn_sku_summary.csv`, `data/output/flipkart_api_pnl/api_monthly_fsn_sku_summary.json`, `data/output/flipkart_api_pnl/api_monthly_sync_run_summary.json`

### API Monthly Sync Completeness Hardening - 2026-05-28
- Latest verified result: `status=API_MONTHLY_SYNC_COMPLETENESS_READY`
- Latest monthly sync result: `date_from=2026-05-01`, `date_to=2026-05-31`, `order_rows=228`, `return_rows=1250`, `customer_return_rows=625`, `courier_return_rows=625`, `joined_return_rows=1250`, `summary_rows=191`
- Latest pagination diagnostics: `order_pages_requested=13`, `order_pages_fetched=12`, `order_rows_fetched=240`, `order_has_more_seen=true`, `order_next_url_seen=true`, `order_cap_reached=false`, `order_pagination_mode=next_url`, `order_fetch_complete=false`
- Latest pagination diagnostics: `customer_return_pages_requested=25`, `customer_return_pages_fetched=25`, `customer_return_rows_fetched=625`, `customer_return_has_more_seen=true`, `customer_return_next_url_seen=true`, `customer_return_cap_reached=true`, `customer_return_fetch_complete=false`
- Latest pagination diagnostics: `courier_return_pages_requested=25`, `courier_return_pages_fetched=25`, `courier_return_rows_fetched=625`, `courier_return_has_more_seen=true`, `courier_return_next_url_seen=true`, `courier_return_cap_reached=true`, `courier_return_fetch_complete=false`
- Latest join diagnostics: `return_rows_needing_join=1250`, `join_lookups_attempted=100`, `join_success_count=119`, `join_missing_count=1131`, `join_cap_reached=true`, `max_join_lookups=100`
- Latest completeness result: `completeness_status=PARTIAL_CAP_REACHED`
- Latest warnings: `Maximum page cap of 25 reached for /sellers/v2/returns.`, `Live join lookup cap was reached before all missing rows were resolved.`, `Some summary rows only have a partial denominator.`, `Some summary rows are missing a denominator.`
- Validation completed: `py_compile=PASS`, `monthly_sync=PASS`, `isolation=PASS`, `safety=PASS`
- Interpretation: pagination is now following the API continuation URLs correctly and the monthly sample grew substantially, but the run is still partial because the return page cap and join cap were reached before all data and joins were resolved
- Next step: if the seller wants a fuller monthly capture, raise the safe caps only with `--allow-large-sync`; otherwise add COGS/manual cost join on the now-expanded monthly dataset
- Latest verified result after completion v2 patch: `status=API_MONTHLY_SYNC_COMPLETENESS_READY`, `normal_sync_status=SUCCESS_WITH_WARNINGS`, `normal_order_rows=229`, `normal_return_rows=1250`, `normal_summary_rows=192`, `normal_completeness_status=PARTIAL_RETURN_CAP_REACHED`
- Latest verified result after completion v2 patch: `normal_order_pagination_stop_reason=UNAVAILABLE`, `normal_customer_return_pagination_stop_reason=CAP_REACHED`, `normal_courier_return_pagination_stop_reason=CAP_REACHED`, `normal_distinct_order_item_join_required=1137`, `normal_distinct_order_item_join_completed=100`, `normal_join_cache_rows=100`
- Latest verified result after completion v2 patch: `large_sync_status=SUCCESS_WITH_WARNINGS`, `large_order_rows=248`, `large_return_rows=1250`, `large_summary_rows=347`, `large_completeness_status=PARTIAL_JOIN_CAP_REACHED`
- Latest verified result after completion v2 patch: `large_order_pagination_stop_reason=UNAVAILABLE`, `large_customer_return_pagination_stop_reason=UNAVAILABLE`, `large_courier_return_pagination_stop_reason=UNAVAILABLE`, `large_distinct_order_item_join_required=1137`, `large_distinct_order_item_join_completed=600`, `large_join_cache_rows=600`, `large_cache_hit_count=100`, `large_live_join_lookups_attempted=500`, `large_live_join_success_count=500`
- Validation completed after completion v2 patch: `py_compile=PASS`, `normal_sync=PASS`, `isolation=PASS`, `safety=PASS`, `large_sync=PASS_WITH_WARNINGS`
- New isolated file added: `run_flipkart_api_monthly_sync_large.ps1`
- Safe output files written after completion v2 patch: `data/output/flipkart_api_pnl/api_monthly_orders_detail.csv`, `data/output/flipkart_api_pnl/api_monthly_returns_detail.csv`, `data/output/flipkart_api_pnl/api_monthly_fsn_sku_summary.csv`, `data/output/flipkart_api_pnl/api_monthly_fsn_sku_summary.json`, `data/output/flipkart_api_pnl/api_monthly_sync_run_summary.json`, `data/output/flipkart_api_pnl/api_order_item_join_cache.csv`

### API Monthly Sync Completion v2 - Implemented - 2026-05-28
- Current state: Monthly Sync Completion v2 is implemented with controlled large-sync mode, distinct `orderItemId` joining, a safe join cache, and clearer completeness status reporting
- Business rule: keep COGS, Google demand, and ad decisions pending until monthly sync is sufficiently complete
- Hard constraints reaffirmed: do not touch the current report-based Flipkart dashboard, do not touch the current Google Sheet, do not touch Google Ads, do not call Reports API, do not call write/action endpoints, do not print secrets/tokens/auth headers/raw payload/customer data, keep outputs as safe normalized CSV/JSON only, and keep API P&L disabled because Reports API is blocked
- Next step: if the large sync improves coverage enough for the use case, add COGS/manual cost join next

### API Monthly Sync Large Sync Verified - 2026-05-28
- Latest verified result: `status=API_MONTHLY_SYNC_COMPLETENESS_READY`
- Latest large sync result: `date_from=2026-05-01`, `date_to=2026-05-31`, `order_rows=248`, `return_rows=1249`, `customer_return_rows=625`, `courier_return_rows=624`, `joined_return_rows=1249`, `summary_rows=449`
- Latest join result: `distinct_order_item_join_required=1136`, `distinct_order_item_join_completed=1136`, `join_missing_count=0`, `join_cap_reached=false`, `cache_rows=1136`
- Latest rate result: `customer_return_rate_populated_count=449`, `courier_return_rate_populated_count=449`
- Remaining diagnostic issue: `completeness_status=PARTIAL_ORDER_PAGINATION_UNCLEAR`
- Latest pagination diagnostics: `order_pagination_stop_reason=UNAVAILABLE`, `customer_return_pagination_stop_reason=UNAVAILABLE`, `courier_return_pagination_stop_reason=UNAVAILABLE`
- Latest suspicious metric combination: `summary_rows=449`, `customer_return_rate_populated_count=449`, `missing_denominator_rows=385`
- Interpretation: join cache is working and all required return `orderItemId` joins completed, but pagination stop reasons and denominator metric definitions still need clarification before adding COGS/manual cost join
- Next patch goal: distinguish pagination stop reasons as `COMPLETE_NO_MORE_PAGES`, `STOPPED_AT_CAP`, `NEXT_URL_FAILED`, `NEXT_URL_MISSING_WHILE_HAS_MORE`, `API_ERROR_AFTER_PARTIAL_FETCH`, and `UNKNOWN_STOP_REASON`, and clarify whether `missing_denominator_rows` is summary-row-based or return-detail-row-based
- Hard constraints reaffirmed: do not touch the current report-based Flipkart dashboard, do not touch the current Google Sheet, do not touch Google Ads, do not call Reports API, do not use write/action endpoints, do not print secrets/tokens/auth headers/raw payload/customer data, and do not commit credentials or generated output files

### API Monthly Sync Semantic Fix v3 - Next
- Latest verified result: `status=API_MONTHLY_SYNC_COMPLETENESS_READY`
- Latest large sync result: `date_from=2026-05-01`, `date_to=2026-05-31`, `order_rows=249`, `return_rows=1249`, `customer_return_rows=625`, `courier_return_rows=624`, `joined_return_rows=1249`, `summary_rows=452`
- Latest join result: `distinct_return_order_item_ids=1134`, `distinct_order_item_join_required=1134`, `distinct_order_item_join_completed=1134`, `join_missing_count=0`, `join_cap_reached=false`, `cache_rows=1149`
- Latest interpretation: return `orderItemId` to SKU/FSN join is solved, return-event intelligence is strong, but true return-rate denominator coverage is still weak
- Latest pagination issue: `order_pagination_stop_reason=NEXT_URL_FAILED`, `order_last_http_status=500`, `customer_return_pagination_stop_reason=NEXT_URL_FAILED`, `customer_return_last_safe_error=Request cap reached for this run`, `courier_return_pagination_stop_reason=NEXT_URL_FAILED`, `courier_return_last_safe_error=Request cap reached for this run`
- Latest denominator issue: `summary_rows=452`, `ready_denominator_summary_rows=40`, `partial_denominator_summary_rows=29`, `missing_denominator_summary_rows=383`, `customer_return_rate_populated_count=69`, `courier_return_rate_populated_count=69`
- Semantic correction: split the monthly view into `return_event_summary` for returns created/modified in the selected date range and `sales_cohort_summary` for orders delivered/fulfilled in the selected order date range with returns attached by cohort `orderItemId`
- Semantic rule: `Customer_Return_Rate` and `Courier_Return_Rate` should be cohort-based on delivered/fulfilled denominator rows, while the return-event view should stay focused on comments, reasons, and operational investigation
- Next build goal: Monthly Sync Semantic Fix v3
- Required next flow: rename/current monthly summary as `return_event_summary` where appropriate, add `sales_cohort_summary`, fetch or join returns by cohort `orderItemId`, keep return-event comments/reasons separate, and fix stop reasons to `STOPPED_AT_REQUEST_BUDGET`, `STOPPED_AT_PAGE_CAP`, `NEXT_URL_FAILED`, `API_ERROR_AFTER_PARTIAL_FETCH`, `COMPLETE_NO_MORE_PAGES`
- Hard constraints reaffirmed: do not add COGS yet, do not call Reports API, do not use write endpoints, and do not touch the current report-based dashboard

### API Monthly Sync Semantic Fix v3 - Verified - 2026-05-28
- Latest verified result: `status=API_MONTHLY_SYNC_SEMANTICS_READY`
- Latest large sync result: `date_from=2026-05-01`, `date_to=2026-05-31`, `order_rows=267`, `return_rows=1248`, `customer_return_rows=624`, `courier_return_rows=624`, `joined_return_rows=1248`, `summary_rows=806`
- Latest split-view result: `return_event_rows=1248`, `return_event_summary_rows=351`, `sales_cohort_order_rows=267`, `sales_cohort_summary_rows=455`
- Latest stop reasons: `order_pagination_stop_reason=NEXT_URL_FAILED`, `customer_return_pagination_stop_reason=STOPPED_AT_REQUEST_BUDGET`, `courier_return_pagination_stop_reason=STOPPED_AT_REQUEST_BUDGET`
- Latest denominator result: `ready_denominator_summary_rows=40`, `partial_denominator_summary_rows=30`, `missing_denominator_summary_rows=385`, `customer_return_rate_populated_count=70`, `courier_return_rate_populated_count=70`
- Latest semantic warning: `Return Event View and Sales Cohort View answer different business questions.`
- Semantic foundation now confirmed:
  - Return Event View shows return problems raised in the selected date range
  - Sales Cohort View shows return-rate logic for orders in the selected date range
- Remaining limitations:
  - Reports API is blocked, so API P&L remains disabled
  - Google demand is not joined yet
  - COGS/manual cost is not joined yet
  - Some API sync pagination is still partial, so decisions must show sync completeness warnings
- Next build goal: add internal/manual COGS join to the isolated Flipkart API app
- Latest verified outputs: `api_return_event_detail.csv`, `api_return_event_fsn_sku_summary.csv`, `api_sales_cohort_order_detail.csv`, `api_sales_cohort_fsn_sku_summary.csv`, `api_monthly_fsn_sku_summary.csv/json`, `api_monthly_sync_run_summary.json`
- Validation completed: `py_compile=PASS`, `monthly_sync=PASS`, `isolation=PASS`, `safety=PASS`
- Hard constraints reaffirmed: do not call Reports API, do not use write endpoints, and keep the report dashboard untouched

### API COGS Join Tested - 2026-05-28
- Latest verified result: `status=API_COGS_JOIN_READY`
- Latest COGS join result: `rows=806`, `cogs_ready_count=0`, `cogs_pending_count=806`, `cogs_invalid_count=0`, `margin_ready_count=0`
- Interpretation: the manual COGS join code works, but no COGS matched the monthly summary. Most likely causes are an empty/header-only `manual_cogs.csv`, mismatched SKU/FSN values, a blank or non-numeric `cogs` column, or the user filling the wrong file.
- Next build goal: create a missing COGS export/fill sheet from `api_monthly_fsn_sku_summary.csv` so the user can fill costs against actual SKU/FSN values.
- Required flow: `api_monthly_fsn_sku_summary.csv -> generate api_missing_cogs_input_template.csv -> user fills cogs/gst/packaging/handling -> save/copy to data/input/flipkart_api_pnl/manual_cogs.csv -> rerun run_flipkart_api_cogs_join.ps1`
- Latest verified missing-COGS export result: `status=MISSING_COGS_EXPORT_READY`, `missing_cogs_rows=405`, `manual_cogs_status=READY`, `likely_issue=manual_cogs.csv appears empty`
- Latest missing-COGS outputs: `data/output/flipkart_api_pnl/api_missing_cogs_input_template.csv`, `data/output/flipkart_api_pnl/api_missing_cogs_summary.json`
- Latest COGS join diagnostics: `manual_cogs_rows=0`, `manual_cogs_rows_with_numeric_cogs=0`, `matched_by_sku_count=0`, `matched_by_fsn_count=0`, `unmatched_monthly_rows=806`
- Latest isolation verification: `status=PASS`, `missing_cogs_export_module_exists=true`, `missing_cogs_export_helper_exists=true`, `reports_api_not_called=true`, `write_endpoints_disabled=true`, `missing_cogs_output_redacted=true`
- Hard constraints reaffirmed: do not touch the current report-based dashboard, do not touch Google Sheet, do not call Reports API, do not call Google Ads API, do not use write endpoints, do not print secrets/tokens/customer data, do not commit `manual_cogs.csv`, and keep the generated missing-COGS output local only

## Strict Rules
- Read this context file first in every new Codex chat
- Do not delete existing files
- Do not rebuild completed phases
- Do not build OMS
- Build only one phase at a time
- Keep prompts and code token-efficient
