# Release shipments held with exchange

GitHub Actions workflow that clears the exchange hold on Kibo shipments whose
`shipment.itemscanceled` event came back with `Shipment held with exchange`, then flags
those events in BigQuery so they get reprocessed.

## Repository layout

```
release_held_exchange_shipments.py
requirements.txt
.github/workflows/shipments-resolver.yml
```

`shipments-resolver.yml` is the single workflow for every script in the repository; this
one is the `release-held-exchange` job inside it.

> **Disabled.** This job no longer runs on a schedule and is excluded from the `all`
> option. It runs only when `release-held-exchange` is picked by name from the
> workflow's manual dispatch menu. To re-enable it in `all`, add
> `|| inputs.scripts == 'all'` back to the job's `if:` condition.

## Repository secrets

| Secret | Content |
| --- | --- |
| `TIL_BIGQUERY_CREDS` | Service account JSON for `tlg-wlfs-prd` |
| `KIBO_API_CREDS` | `{"client_id": "...", "client_secret": "..."}` |

The service account needs BigQuery **Job User** on the project and **Data Editor** on the
`til` dataset. Data Viewer is not enough here: the last step is an `UPDATE` statement.

## What the run does

1. Runs the held-with-exchange query against `tlg-wlfs-prd.til.prd_tilEvents`:

   ```sql
   SELECT ... FROM `tlg-wlfs-prd`.til.prd_tilEvents til1
   WHERE til1.eventType = 'shipment.itemscanceled'
     AND til1.warningMessage LIKE '%Shipment held with exchange%'
     AND NOT EXISTS (
         SELECT 1 FROM `tlg-wlfs-prd`.til.prd_tilEvents til2
         WHERE til2.eventType = 'shipment.itemscanceled'
           AND (til2.warningMessage IS NULL OR til2.warningMessage = '')
           AND til2.orderNumber = til1.orderNumber
     )
   ORDER BY eventTimestamp DESC
   ```

   By default rows already flagged `toBeReprocessed` are left out, so a repeat run does not
   keep re-sending yesterday's shipments. Pass `--include-already-marked` to process them
   anyway.

2. Drops the events that hit the **retry limit**: a `transactionId` that already appears
   in more than `--max-rows-per-transaction` (default 2) `shipment.itemscanceled` rows has
   been attempted enough, so it is reported as `retry_limit_reached` and neither released
   nor flagged. The count is taken over the whole event type rather than over the filtered
   set, because an earlier attempt is usually already flagged `toBeReprocessed` and would
   otherwise be invisible; other event types sharing the same `transactionId` are excluded
   so they cannot inflate it. Such an event needs a look by hand — repeated holds mean the
   `holdExchangeProcess` flip is not sticking. `0` disables the limit.

3. Reads out of the `requestPayload` column of each row:

   | Value | Payload field |
   | --- | --- |
   | `externalOrderId` | `orderNumber` |
   | `shipmentNumber` list | `entityId` |
   | `tenantId` | `x-vol-tenant` |
   | `siteId` | `x-vol-site` |

   Fields are looked up case-insensitively at any nesting depth, so `x-vol-tenant` is
   found whether it sits at the top level, inside `headers`, or inside a list of header
   objects. `entityId` may hold a single value, a list, or several ids in one separated
   string; every distinct one becomes its own Kibo call and its own CSV row. A row whose
   payload has no `entityId`, no tenant or no site is reported as `skipped` with the
   missing fields named, and is never flagged for reprocessing.

4. Reads each shipment and adds a missing `shipmentOrderNumber`:

   ```
   GET https://t{tenantId}.tp3.mozu.com/api/commerce/shipments/{shipmentNumber}
   ```

   When the shipment carries no `shipmentOrderNumber`, one is derived from its
   `externalOrderId` by replacing the **6th character**, counting the hyphens, with `A`:

   | `externalOrderId` | `shipmentOrderNumber` |
   | --- | --- |
   | `DG-EU-01630714` | `DG-EUA01630714` |

   and written back before the hold is released, so whatever reprocesses the shipment
   afterwards has it:

   ```
   PUT https://t{tenantId}.tp3.mozu.com/api/commerce/shipments/{shipmentNumber}/data?merge=true

   {"shipmentOrderNumber": "DG-EUA01630714"}
   ```

   The `externalOrderId` is taken from the Kibo shipment, falling back to the one in the
   event payload. The `shipmentOrderNumber` is looked for both at the top level of the
   shipment and inside its `data` object, since anything written through
   `/data?merge=true` lands in `data`.

   | Situation | `backfill_action` | Hold released? |
   | --- | --- | --- |
   | already has a `shipmentOrderNumber` | `already_present` | yes |
   | added successfully | `added` | yes |
   | `externalOrderId` missing or under 6 characters | `not_derivable` | yes, with a warning |
   | the write failed | `add_failed` | **no** — the next run retries the pair |

   Set the `backfill_shipment_order_number` input to `false` (or pass
   `--no-backfill-shipment-order-number`) to skip the whole step, `GET` included, and
   only release holds.

5. Releases the hold:

   ```
   PUT https://t{tenantId}.tp3.mozu.com/api/commerce/shipments/{shipmentNumber}/data?merge=true
   x-vol-tenant: {tenantId}
   x-vol-site:   {siteId}

   {"holdExchangeProcess": false}
   ```

   Note the host carries only the tenant; the site travels in the header.

6. Sets `toBeReprocessed = TRUE` on the events from step 1, identified by the
   `transactionId` column:

   ```sql
   UPDATE `tlg-wlfs-prd.til.prd_tilEvents`
   SET toBeReprocessed = TRUE
   WHERE CAST(transactionId AS STRING) IN UNNEST(@transaction_ids)
     AND eventType = 'shipment.itemscanceled'
     AND warningMessage LIKE '%Shipment held with exchange%'
   ```

   The last two predicates matter: a `transactionId` is shared by every row of the same
   transaction, including other event types, retries and request/response pairs, so
   without them the update reaches well beyond the rows the query returned. The flag is
   written as `TRUE`, `1` or `'true'` depending on the column's declared type. A
   shipment whose `shipmentOrderNumber` write failed is never flagged, because its hold
   was not released either.

   The run logs how many rows were flagged against how many transactionIds, and warns when
   the two differ. More rows than transactionIds means a transaction carries several held
   events; fewer means some rows were already flagged or are still in the streaming
   buffer.

   By default (`--mark-scope released`) an event is flagged only when **all** of its
   shipments were released, so a partial failure is retried on the next run instead of
   being silently closed. `--mark-scope all` flags every event the query returned,
   `--mark-scope none` flags nothing.

Kibo tokens come from `https://home.mozu.com/api/platform/applications/authtickets/oauth`,
cached per `tenantId`, refreshed on 401, with backoff on 429/5xx.

## Running it

It does not run on its own. Run it from Actions → **Shipments resolver** → Run workflow,
with `scripts` set to `release-held-exchange`. The `all` option deliberately skips this
job.

| Input | Default | Notes |
| --- | --- | --- |
| `scripts` | `all` | Must be set to `release-held-exchange`; `all` skips this job |
| `dry_run` | `false` | Reads each shipment and reports everything, but writes nothing to Kibo and runs no update |
| `numbers` | empty | Comma separated `orderNumber`s to restrict the run |
| `limit` | `0` | Cap on the number of events (0 = no limit) |
| `kibo_host` | `tp3.mozu.com` | Kibo host suffix |
| `mark_scope` | `released` | `released`, `all` or `none` (see step 6) |
| `max_rows_per_transaction` | `2` | Retry limit per `transactionId` (0 = no limit) |
| `include_already_marked` | `false` | Also process events already flagged |
| `backfill_shipment_order_number` | `true` | Add a missing `shipmentOrderNumber` from the `externalOrderId` before releasing the hold (see step 4) |

The `warehouse` and `oms_status` inputs belong to the GXO job and are ignored here.

Before the first live run, trigger it once with `dry_run` on and check the artifact: it
shows the exact URL, tenant, site and shipment numbers that would be called.

## Running it locally

```bash
pip install -r requirements.txt
export TIL_BIGQUERY_CREDS="$(cat til-service-account.json)"
export KIBO_API_CREDS="$(cat kibo_credentials.json)"
python release_held_exchange_shipments.py --dry-run
```

## Output

Every run uploads `release-held-exchange-shipments-results`, a CSV with one row per
shipment: the transactionId, order number, externalOrderId, tenant, site, shipment number,
event timestamp, the attempt count behind the retry limit, the `externalOrderId` Kibo
itself reports, the `shipmentOrderNumber` found before the run and the one written
(`kibo_external_order_id`, `shipment_order_number_before`, `shipment_order_number_set`,
`backfill_action`), the action taken, any error, the Kibo response excerpt, the
correlation id sent as `x-vol-correlation`, and whether the event was flagged. The
action is `released`, `would_release`, `backfill_failed`, `read_failed`,
`release_failed`, `retry_limit_reached` or `skipped`. A condensed table also goes to the job summary. The job exits with code
2 when any shipment failed or the update could not be applied; reaching the retry limit is
not counted as a failure, so a permanently stuck order does not turn every run red.

## Notes

- Column names are resolved case-insensitively against `INFORMATION_SCHEMA.COLUMNS`, so
  `requestPayload` / `request_payload` and `transactionId` / `transaction_id` both work.
  A missing `transactionId` stops the run up front, since nothing could be flagged. If
  no `toBeReprocessed`-style column exists, the releases still happen and the update step
  reports the missing column rather than failing silently.
- BigQuery cannot run DML against rows still in the streaming buffer (roughly the last 30
  minutes of inserts). Such an event simply stays unflagged and is picked up by the next
  run.
- `concurrency` is shared by every job in `shipments-resolver.yml`, so a second run queues
  behind the first instead of double-sending.
