# Seller knowledge routing

Start by verifying the Git origin or project identity and reading the applicable local instructions. Use [project-registry.yaml](project-registry.yaml) to resolve repository IDs and the [combined graph](https://app.graphify.com/priyank-s-workspace/graph/cross?group=97ce4daa-afde-439b-acb4-ec5b07bde449&title=SPARKWORLD%20Seller%20Operations).

| Durable subject | Canonical repository under `priyankyi` |
| --- | --- |
| Amazon seller procedures and catalogue intake decisions | `Amazon-Seller-Account` |
| Flipkart/Shopsy operations, cases and monitor outcomes | `Flipkart-Seller-Account` |
| Myntra integration research, access and rollout decisions | `myntra-seller-automation` |
| Snapdeal claims and shared POD workflow | `Snapdeal-and-POD` |
| Android implementation and app engineering | `SparkWorld-AutoDrive` |
| Analytics, master data, report ingestion and marketplace integrations | `ecommerce-automation-analysis` |

1. Recall the owning repository by its explicit ID and query its graph first. For a cross-project question, query the combined graph or targeted member graphs and recall each relevant member explicitly. Group-ID recall returned HTTP 404 even after the combined graph was queryable. Save durable facts once to the owner.
2. Qualify every result by repository, file or decision, commit or observation date, and evidence status. Disambiguate repeated names such as `knowledge.py` and `DriveUpload` using the repository and path. Check graph commit against the selected remote branch and the local HEAD, dirty paths and upstream divergence when a checkout is available. If retrieval omits relevant material, read the current authorized source.
3. Keep `published`, `auto_published` (when reported) and candidates distinguishable. Check provenance and date even for published records. Retain conflicting or superseded dated observations in their original homes, with references to current ownership. The December 13 human-published Flipkart routing decision is recorded in the dedicated project (`mem-90b349e3601bd92500a288d2afc29c05`) and the mixed archive (`mem-e204d2af15ce1b33a584f3b3ac89b550`). Send new Flipkart operating observations and monitor outcomes to the dedicated project.
4. Preserve identifiers as strings, including leading zeros, and retain seller and marketplace scopes. A seller SKU, FSN, ASIN, listing ID or Myntra style is a separate identifier. Establish pack, variant, finish and product identity from exact evidence.
5. Keep Snapdeal `SA8921` and `S616EB` separate. Use marketplace and seller/account plus a suitable record key, such as suborder ID for a Snapdeal return and courier/AWB plus bundle ID or seller-scoped claim context for evidence. Treat courier/AWB-only matching inside legacy workflows as scoped and flag collisions. Distinguish uploaded, verified, registered, submitted and accepted with their own evidence. Consult the live Claim Register, marketplace, inventory, ledger or authorization system when current state is needed. Keep original evidence and private identifiers in their existing authorized sources.
