# Reprocess stuck preorder shipments

Manual GitHub Actions job that finds preorder shipments sitting on **Validate Items In
Stock** at a GXO warehouse with no `PICKED` event, and flags their creation event in
BigQuery so it is sent again.

## Repository layout

```
reprocess_stuck_preorders.py
requirements.txt
.github/workflows/shipments_resolver.yml
```

`shipments_resolver.yml` is the single workflow for every script in the repository; this
one is the `reprocess-preorders` job inside it. It runs under the `all` option and on its
own from the dispatch menu.

## Repository secrets

| Secret | Content |
| --- | --- |
| `BI_BIGQUERY_CREDS` | Service account JSON for `tlg-business-intelligence-prd` |
| `TIL_BIGQUERY_CREDS` | Service account JSON for `tlg-wlfs-prd` |
| `KIBO_API_CREDS` | `{"client_id": "...", "client_secret": "..."}` |

The `tlg-wlfs-prd` service account needs BigQuery **Job User** on the project and **Data
Editor** on the `til` dataset. Data Viewer is not enough: the last step is an `UPDATE`
statement. The BI service account only reads, so Data Viewer is enough there.

## What the run does

1. **Candidates** — reads the active shipments from
   `tlg-business-intelligence-prd.til.oms_active_shipments`, keeping only rows where

   | Column | Must be |
   | --- | --- |
   | `shipmentStatus` | `READY` |
   | `fulfillmentStatus` | `Validate Items In Stock` |
   | `shipment_order_number` | matching the LIKE pattern, default `%` |

   with each row's `tenant_id` and `site_id`. Either status filter can be switched off
   by passing an empty string; both are compared case-insensitively with the
   surrounding whitespace trimmed.

   The `shipment_json` column holds the Kibo shipment, so the fulfilment location and
   the preorder flag are read from it in the same query:

   ```sql
   AND UPPER(COALESCE(
         JSON_VALUE(shipment_json, '$.fulfillmentLocationCode'),
         JSON_VALUE(shipment_json, '$.assignedLocationCode'),
         ''
   )) LIKE UPPER(@location_pattern)
   AND EXISTS (
         SELECT 1
         FROM UNNEST(JSON_QUERY_ARRAY(shipment_json, '$.items')) AS line_item
         WHERE LOWER(IFNULL(JSON_VALUE(line_item, '$.data.preorder'), '')) = 'true'
   )
   ```

   This is a prefilter, not the decision: `shipment_json` is a snapshot and can lag, so
   step 3 re-checks both against the live shipment. It keeps the Kibo calls down to the
   rows that can still qualify, which is what makes the default `%` pattern affordable.
   `--no-json-prefilter` turns it off, and the run falls back to one HTTP call per
   candidate. If the column is missing the script warns and does the same, rather than
   failing.

2. **No PICKED event** — drops every shipment that already has one in
   `tlg-wlfs-prd.til.prd_shipmentStatus`:

   ```sql
   SELECT DISTINCT shipmentOrderNumber
   FROM `tlg-wlfs-prd`.til.prd_shipmentStatus
   WHERE eventType = 'PICKED'
     AND shipmentOrderNumber IN UNNEST(@sons)
   ```

3. **Kibo gate** — `GET /api/commerce/shipments?filter=externalOrderId=={externalOrderId}`,
   keeping the shipment of the order that carries this `shipmentOrderNumber` and passes
   all three conditions:

   | Condition | Where it is read |
   | --- | --- |
   | `activeTaskName` is `Validate Items In Stock` | `workflowState.activeTaskName`, with the active entry of `taskList` as a fallback |
   | `fulfillmentLocationCode` LIKE `%GX%` | top level, then anywhere in the shipment |
   | at least one line item is a preorder | `items[].data.preorder` is `"true"` |

   The preorder flag is read from `items[]` only, never from `reassignedItems[]`, so the
   REASSIGNED parent of a split shipment is not dragged in by the item that left it.

4. **Age gate** — reads the latest `lastModifiedDate` per shipment from
   `tlg-wlfs-prd.til.prd_shipmentCreation` and keeps the shipment only when it is older
   than **24 working hours**. Working hours run around the clock Monday to Friday and
   stop over the weekend, so a creation last modified at Friday 18:00 reaches 24 working
   hours at Monday 18:00. Where a shipment has several creation rows (the original send
   and its retries) the most recent one is judged, so an already-retried shipment does
   not look stale.

5. **Flag** — the only write:

   ```sql
   UPDATE `tlg-wlfs-prd`.til.prd_shipmentCreation
   SET toBeReprocessed = TRUE
   WHERE CAST(shipmentOrderNumber AS STRING) IN UNNEST(@sons)
   ```

   Rows already carrying `toBeReprocessed = TRUE` are skipped unless
   `--include-already-marked` is passed. Nothing is ever written to Kibo.

Column names are resolved case-insensitively against the real schema, so
`shipmentOrderNumber` / `shipment_order_number` and `lastModifiedDate` /
`last_modified_date` both work.

## Dispatch inputs

| Input | Default | Meaning |
| --- | --- | --- |
| `dry_run` | `false` | Run every check and read, write nothing |
| `numbers` | empty | Comma separated `shipmentOrderNumber`s to restrict the run |
| `limit` | `0` | Maximum candidates to read, 0 = no limit |
| `kibo_host` | `tp3.mozu.com` | Kibo host suffix |
| `preorder_shipment_pattern` | `%` | LIKE pattern for `shipment_order_number` |
| `preorder_active_task` | `Validate Items In Stock` | Required `activeTaskName`, empty = any |
| `preorder_location_pattern` | `%GX%` | LIKE pattern for `fulfillmentLocationCode` |
| `preorder_min_working_hours` | `24` | How old `lastModifiedDate` must be, in working hours |

The two status filters are not dispatch inputs: their defaults (`READY` and
`Validate Items In Stock`) are the behaviour the job is for, and `--oms-status` /
`--fulfillment-status` change them on a local run. Each Kibo lookup is one HTTP call
per candidate that survives the SQL filters. With the prefilter on, that is already a
small set; narrow it further with `preorder_shipment_pattern` or `limit` if needed.

## Command line flags

The job exposes the four inputs above. These exist on the script as well, for local runs:

| Flag | Meaning |
| --- | --- |
| `--oms-status` | `shipmentStatus` to keep in `oms_active_shipments`, default `READY` |
| `--fulfillment-status` | `fulfillmentStatus` to keep in `oms_active_shipments`, default `Validate Items In Stock` |
| `--no-require-preorder` | Drop the `data.preorder = true` condition, in the prefilter and the Kibo gate |
| `--no-json-prefilter` | Do not read the location and preorder flag out of `shipment_json` |
| `--include-already-marked` | Also flag rows whose `toBeReprocessed` is already true |
| `--batch-size`, `--page-size`, `--timeout`, `--max-retries` | Transport tuning |

```bash
python reprocess_stuck_preorders.py --dry-run --limit 5
python reprocess_stuck_preorders.py --dry-run --shipment-order-numbers SC-USB00009767
python reprocess_stuck_preorders.py
```

## Output

A per-shipment CSV (`reprocess_stuck_preorders_results.csv`, uploaded as a run artifact
for 30 days) and a job summary table. Every candidate appears with the reason it was or
was not flagged, in the `action` column:

| `action` | Meaning |
| --- | --- |
| `flagged` | Flagged `toBeReprocessed = TRUE` |
| `would_flag` | Dry run: would have been flagged |
| `too_recent` | Under the working-hour threshold |
| `already_flagged` | `toBeReprocessed` was already true |
| `already_picked` | A `PICKED` event already exists |
| `kibo_gate_failed` | Wrong task, wrong location, or not a preorder; the reason is in `error` |
| `no_creation_row` / `no_last_modified` | Nothing to judge in `prd_shipmentCreation` |
| `no_kibo_shipment` / `no_matching_shipment` / `kibo_error` | The Kibo lookup found nothing usable |

The script exits non-zero only when the `UPDATE` itself fails; a shipment that fails a
gate is reported, not an error.
