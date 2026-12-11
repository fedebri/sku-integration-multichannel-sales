# SKU Integration for Multichannel Sales

Imagine a retailer selling through its own store and a marketplace. Two supplier feeds report **24 and 19 units** of the same product. The store catalog lists **21**. How many units should the team plan to offer?

This project reconciles the feeds into one row per product. In this example, **19 units** is the shared stock reference. Listing 19 independently on each channel could promise 38 units against the same stock. The team can use the export to check listings, investigate missing records and decide how to allocate those 19 units.

[Explore the worked example](sku_reconciliation_walkthrough.ipynb) · [Read the implementation](sync_sku_inventory.py) · [Run the integration](#run-the-integration) · [Technical reference](#technical-reference)

## Decisions the export supports

The notebook uses seven synthetic products. Four products have stock figures from both suppliers. Of their **40 confirmed units**, **27** belong to products in the catalog and **13** belong to a product with no listing. Three more products lack a second stock observation.

| Product ID | Supplier A | Supplier B | Catalog | Stock reference | Next step |
| --- | ---: | ---: | ---: | ---: | --- |
| `012345678` | 24 | 19 | 21 | 19 | Check the two excess units shown in the catalog before splitting stock across channels. |
| `034567890` | 0 | 4 | 2 | 0 | Review replenishment and the live listing. |
| `045678901` | 13 | 16 | — | 13 | Check whether this product should be listed. |
| `056789012` | 5 | — | 5 | — | Verify stock with supplier B before offering it. |
| `099999999` | — | — | 3 | — | Trace the existing listing to a current source of supply. |

**A blank means unconfirmed. Zero means a supplier reported zero and both feeds are present.** The CSV keeps the original observations so a category manager can see why a product needs attention.

The policy assumes both feeds describe the same pool of stock and quote comparable prices. For paired products, the lower quantity limits exposure and the higher unit price gives a conservative cost reference. For the first product, the suppliers quote 9.10 and 9.40 per unit. The reference value is 19 × 9.40 = 178.60. Retail pricing, channel margins, reservations and publishing remain separate decisions.

## How the integration works

```mermaid
flowchart LR
    A["Supplier A · CSV"] --> S["Validate IDs, prices and units"]
    B["Supplier B · TXT"] --> S
    S --> P["Full outer join on product ID"]
    P --> C["Full outer join with catalog"]
    J["JSON API or zipped XML example"] --> C
    C --> R["Availability, discrepancies and review priority"]
    R --> O["One CSV row per product"]
```

The [inventory sync script](sync_sku_inventory.py) and the [reconciliation walkthrough](sku_reconciliation_walkthrough.ipynb) normalize product IDs to nine digits, then call `build_integrated_dataset(source_a, source_b, catalog)`. This function keeps every product, even those present in only one source. It checks the output against the union of the input IDs before export.

The job reads a JSON catalog and the notebook adapts a zipped XML export. Both produce the same 28-column table, ordered by product ID.

The **review priority** names the first supplier or mapping issue to investigate. The notebook also compares listed quantities with confirmed stock. That separate check can find a listing discrepancy even when the supplier rules return `no_action`.

## Run the integration

From the repository root in a Python 3.11 environment, install the versions used for the example and run a single refresh.

```bash
python -m pip install numpy==1.26.4 pandas==2.2.2 chardet==4.0.0
python sync_sku_inventory.py --run-once
```

The default job runs offline. It writes four rows to `sku_sync_demo/output/sku_inventory_latest.csv`. Run the same command again to see the job reuse an unchanged export.

For the seven-product walkthrough, open the notebook and run its cells in order.

```bash
python -m pip install jupyter
jupyter lab sku_reconciliation_walkthrough.ipynb
```

The notebook uses temporary synthetic inputs and saves the result to `output/portfolio_merged_sku_inventory.csv`. Its example includes products reported by only one supplier.

## Technical reference

[Input contracts](#input-contracts) · [Decision rules](#decision-rules) · [CSV schema](#csv-schema) · [Scheduling and configuration](#scheduling-and-configuration) · [Verify a refresh](#verify-a-refresh)

### Input contracts

Each source needs one row per normalized `product_id`. Supplier feeds are headerless. Column positions below start at 1. Unused positions still need delimiters.

| Input | Reader | Fields in the sample layout |
| --- | --- | --- |
| Supplier A | `read_source_a` | 16 fields separated by semicolons. Product ID 1, description 2, supplier 3, list price 4, EAN 5, unit price 6, quantity 9, VAT rate 15, SKU 16. |
| Supplier B | `read_source_b` | 12 pipe-separated fields. AIC 1, EAN 2, product ID 3, supplier 4, description 5, quantity 6, unit price 7, VAT rate 8, list price 9, SKU 10, feed flag 11, trailing empty field 12. |
| Catalog | `read_catalog_api` | A non-empty JSON array or an object containing a `products` array. The XML adapter supplies the same keys. |

AIC and EAN are secondary product identifiers. The job joins on `product_id` because SKUs can differ between suppliers and barcodes can be missing.

<details>
<summary>Example catalog response with all seven required keys</summary>

The `ean` value may be blank or null.

```json
{
  "products": [
    {
      "product_id": "012345678",
      "aic": "AIC000001",
      "ean": "8000000000012",
      "description": "Hydrating Gel 50ml",
      "supplier": "Catalog Brand A",
      "catalog_qty": 21,
      "catalog_unit_price": 9.25
    }
  ]
}
```

</details>

- The readers trim whitespace, accept one to nine digits with an optional trailing `.0`, and pad IDs on the left. Invalid and duplicate keys stop the run.
- Prices accept decimal points or commas. Quantities must be whole units. Negative, non-finite and malformed commercial values stop the run.
- The example uses comparable prices, pack sizes and stock snapshots. Currency conversion, unit conversion and freshness checks would require source-specific rules.
- With `chardet` installed, the job samples the first 100,000 bytes for encoding detection. The fallback is UTF-8.

### Decision rules

1. **Reconcile suppliers.** `reconcile_suppliers` performs a one-to-one full outer join. With both observations, the job selects the lower quantity and the higher unit price independently. Ties use B. With one observation, both selected values stay blank.
2. **Attach the catalog.** A second one-to-one full outer join retains catalog-only products. Catalog values remain separate. Supplier B provides the preferred descriptive fields, followed by A and then the catalog where available. A missing EAN becomes `UNKNOWN` only after these fallbacks.
3. **Assign a review priority.** The first applicable rule in the table wins. A product can still have multiple flags. In particular, a B-only product without a catalog entry has both `stock_verification` and a catalog gap.
4. **Validate and export.** The job requires one row per distinct input ID and a sellable quantity exactly when both suppliers are present. Read identifier columns as text to preserve leading zeros.

| Priority, in order | Trigger | Action |
| --- | --- | --- |
| `stock_verification` | Exactly one supplier reports the product | Check the missing observation and confirm the available units. |
| `catalog_mapping` | Both suppliers are present without a listing, or only the catalog is present | Match the product to its listing or source of supply. |
| `stock_replenishment` | Matched product with zero confirmed units | Check availability before taking more orders. |
| `commercial_review` | Supplier price difference above 5% or quantity difference above 5 units | Check the price basis or stock discrepancy. |
| `no_action` | No rule above applies | No supplier or mapping exception. Compare catalog stock separately before publication. |

### CSV schema

The [Python job](sync_sku_inventory.py) defines the column order in `EXPORT_COLUMNS`. Schema version 2 includes the original observations alongside the selected values. Preserve blank quantities, prices and valuations when importing the CSV.

| Fields | Interpretation |
| --- | --- |
| `product_id`, `aic`, `ean`, `sku`, `description`, `supplier` | Product identity and supplier metadata. A catalog-only product gets the SKU marker `CATALOG_ONLY`. |
| `qty_a`, `qty_b`, `catalog_qty`, `unit_price_a`, `unit_price_b`, `catalog_unit_price` | Individual observations, including those without a counterpart. |
| `supplier_coverage` | `both`, `source_a_only`, `source_b_only` or `neither`. |
| `source_coverage`, `catalog_alignment_status` | Any supplier and the catalog give `supplier_and_catalog` and `matched`. The other pairs are `supplier_only` and `missing_from_catalog`, or `catalog_only` and `missing_from_supplier_feeds`. |
| `sellable_qty`, `stock_constraint_source`, `selected_unit_price`, `selected_price_source` | The paired stock and price references and the source of each. A confirmed quantity still needs a valid listing before it can be offered. |
| `price_gap`, `price_gap_pct`, `stock_gap` | Differences are B minus A. The price gap is rounded to cents. Its absolute value divided by the lower price gives a ratio such as 0.05 for 5%. The ratio is blank if the lower price is zero. |
| `availability_status`, `sellable_inventory_value` | Zero units are `out_of_stock`, 1–5 are `low_stock`, and more than 5 are `in_stock`. Fewer than two observations give `unconfirmed`. Value is quantity times selected unit price, rounded to cents. |
| `price_gap_flag`, `stock_gap_flag`, `catalog_gap_flag`, `review_priority` | Strict thresholds apply to the unrounded ratio and absolute unit gap. Missing comparisons do not trigger gap flags. The catalog flag checks membership. |

### Scheduling and configuration

Schedule the [one-shot command](#run-the-integration) hourly with the repository root as the working directory. Avoid overlapping jobs. To force a refresh or run a local loop, use one of the following commands.

```bash
python sync_sku_inventory.py --run-once --force
python sync_sku_inventory.py --loop-hourly --interval-seconds 3600
```

| Variable | Default and behavior |
| --- | --- |
| `SKU_DEMO_MODE` | `1` uses the embedded catalog and creates missing synthetic files at the default feed paths. `0` requires existing supplier files and a catalog endpoint. |
| `SKU_SYNC_BASE_DIR` | `sku_sync_demo` in offline mode, `sku_sync` otherwise. Keep the two environments separate. |
| `SKU_SYNC_RAW_DIR`, `SKU_SYNC_OUTPUT_DIR`, `SKU_SYNC_STATE_DIR`, `SKU_SYNC_LOG_DIR` | Default to `raw`, `output`, `state` and `logs` under the base directory. |
| `SKU_SOURCE_A_PATH`, `SKU_SOURCE_B_PATH` | Default to `raw/source_a_inventory.csv` and `raw/source_b_inventory.txt`. Explicit file paths take precedence. |
| `SKU_CATALOG_API_URL`, `SKU_CATALOG_API_TOKEN` | Catalog GET endpoint and optional bearer token. A token requires HTTPS. Offline mode makes no network requests. |
| `SKU_API_TIMEOUT_SECONDS`, `SKU_API_RETRIES` | 30 seconds per request and 3 total attempts, including the first request. The job retries connection failures, timeouts and HTTP 408, 429, 500, 502, 503 or 504. |

Set deployment values in the scheduler environment. Keep private feeds, responses, logs, state and exports outside version control. The API example assumes one complete response. A paginated catalog needs an adapter that collects every page before reconciliation.

### Verify a refresh

The paths below are relative to `SKU_SYNC_BASE_DIR`.

- `output/sku_inventory_latest.csv` holds the latest review table. The default script fixture has three rows per source, three paired products and four output rows.
- `state/last_successful_run.json` records `schema_version`, `entry_point`, `versions`, `last_snapshot`, `row_counts`, `output_sha256` and the success time. Check the supplier union, paired count and output count together. The notebook's separate fixture yields six supplier products, four pairs and seven output rows.
- `logs/sync_sku_inventory.log` records the job outcome. In API mode, `raw/catalog_api_last_response.json` stores the seven required product fields from the last validated refresh.
- The job checks both local files and reads the catalog on each run. It skips rebuilding when the input fingerprints, schema version and output checksum still match. Use `--force` to rebuild from the configured inputs.
- Failed validation leaves the previous CSV and success record in place. The CSV and state file are each written through a temporary file and replaced separately. A failed one-shot run exits with a nonzero status. Check the last success time before using a cached export.

## Public scope

This Derver Studio project reproduces the integration logic with fictional records. The private engagement's supplier identities, commercial agreements, source files, endpoints, credentials and deployment details are omitted. The examples describe how the decisions work and make no claim about realized sales or financial results.

The [MIT license](LICENSE) covers the original public materials.
