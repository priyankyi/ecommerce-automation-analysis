# Validation and rollout

## Observed

- Created the native [SPARKWORLD Seller Operations](https://app.graphify.com/priyank-s-workspace/graph/cross?group=97ce4daa-afde-439b-acb4-ec5b07bde449&title=SPARKWORLD%20Seller%20Operations) graph via **Graphs → Cross-Repository → Combine repositories**. The MCP returned kind `workspace`, all six members in graph and current, and excluded X-Bin-Patch. The initial build `99f02953-98af-4ab4-b682-4544b08897d6` served 3,689 nodes. Graphify reported zero detected cross-repository call edges and flagged Apps Script and PowerShell cross-repository linking limits.
- The console selected `main` for all six members. At baseline every promoted commit matched GitHub `main`. Snapdeal's initial async console build settled before the group was created. [project-registry.yaml](project-registry.yaml) records baseline times, branches and full SHAs.
- Group graph queries were repository-qualified. Catalogue intake retrieved Amazon and analytics evidence and the dedicated Flipkart graph provided operational context. Evidence retrieval distinguished both Android `DriveUpload` classes and returned the Snapdeal backend. Analytics retrieved the actual master import and report modules. Broad group retrieval ranked unrelated Flipkart implementation above Myntra research and the published Flipkart routing decision. For those topics, use member graph/source and member Memory as described in [knowledge-routing.md](knowledge-routing.md).
- Group Memory recall returned 404 before and after the graph became ready. Explicit member recall returned decisions for analytics, Flipkart, Myntra, Snapdeal and AutoDrive. The Amazon Memory store returned empty. Inspect its knowledge source. No Memory records were written.

## Computers and source checks

| Location | Observed on 13 December 2026 IST | Pending |
| --- | --- | --- |
| DESKTOP-C24MGB1, analytics | `work/ecommerce-hosted-inspection` was clean on `main`, tracking `origin/main` at `ce3cbe2`, with zero local-only commits at baseline. | Other analytics working copies and deployed dashboard not checked. |
| DESKTOP-C24MGB1, AutoDrive | Clean originless Git checkout at `c9b6c0766a3be5f6cfd889bde0175bf3c3de1dfd`, Android 0.3. Hosted AutoDrive `main` is 0.4. The non-Git `work/source` is Android 0.7.6, newer by source version than either checkout. Local CLI workflow uses `work/graphify-tools/venv`, `work/graphify-input`, and `outputs/SparkWorld-Graphify`. Generated outputs were present. | Working source has no verifiable HEAD or upstream divergence. Installed phone build not checked. |
| DESKTOP-C24MGB1, Snapdeal/POD | Local `outputs/SparkWorld-WebApp` and `Documents/POD APP/snapdeal-cloud/{Code.gs,prepare-disputes.py}` exist outside a Git checkout. Git tracks corresponding snapshots under `webapp/` and `snapdeal/` in Snapdeal-and-POD, and Android 0.7.6 under `android/`. | Deployed Apps Script project/version, host binding, and original Claim Register OCR and scheduler source not checked. |
| DESKTOP-C24MGB1, Flipkart | `Documents/FLIPKART ACCOUNT` contains the operating instructions and `outputs/Flipkart Seller Account` source exports, outside a Git checkout. | Other working copies and actual monitor executions not checked. |
| Amazon and Myntra machines, other computers and deployments | Hosted graphs and GitHub source checked. No verified Amazon or Myntra checkout found on the inspected PC. | Local HEAD, dirty files, unpushed work, local Graphify, production versions and account permissions on other machines were not checked. |

## Normal updates and refresh

1. Save the meaningful change once in its owning repository. Follow that repository's Git review and publication process to update the selected indexing branch.
2. In Graphify **Repositories**, confirm the selected branch under the repository's options. Check **Indexing** for the promoted build and compare the full `graph_stats` commit to the remote branch head. A changed local file or another branch leaves the hosted snapshot at its prior commit until the selected branch is updated and indexed. Use **Repositories → Options → Reindex now** if the correct remote commit is present and automatic promotion stalls.
3. Check the combined member's `inGraph` and `upToDate` flags, the served build ID, and a read-only query. The native product owns group rebuilds. The group editor exposes membership, naming and deletion, with no standalone refresh action observed. If the member is promoted and the group remains stale, retain the existing group and use Graphify support with both build IDs.
4. Check other machines individually against the relevant remote: `git remote -v`, `git status --short --branch`, `git rev-parse HEAD`, and `git rev-list --left-right --count HEAD...@{upstream}` after refreshing the correct tracking ref. For exported or non-Git source check the source/version provenance separately. If needed, compare the installed Android app and the Apps Script deployment version with a versioned release in their existing environments.

## Follow-up and rollback

- Verify the separate Amazon reporting source against the active Windows execution copy. Consider adding its existing repository to Graphify only as a later decision. Keep the six-member baseline for this rollout.
- Start with the checked-in Snapdeal release notes and working Apps Script editor to identify which files and deployed version belong to the paired web app and which belong to the original Claim Register. Compare the Android protocol version on the actual devices. No deployment or seller operations are needed for the Graphify checks.
- Remove the optional combined view via **Graphs → Cross-Repository → SPARKWORLD Seller Operations → Edit combined graph → Delete** if rollback is desired. Revert only the routing documentation commit and remove only the added Graphify routing blocks from local instructions. Preserve the individual graphs, Git history and published historical Memory.
