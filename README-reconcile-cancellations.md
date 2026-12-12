# Reconcile cancellations

Hourly GitHub Actions workflow that follows up on the cancellations already sent to the
warehouse: it confirms what the warehouse acknowledged, sends again what it did not, and
cancels the confirmed ones in Kibo.

It came from the **operational_tools** repository, where the warehouse worker that sends
the first CANCEL event still lives. The two now share exactly one thing — the ledger
table — and no folder, no file and no repository.

## Repository layout

```
reconcile_cancellations.py                      the worker
warehouse_cancellation_api.py                   the GXO and Kibo clients it runs on
cancellation_log.py                             the ledger
sql/warehouse_orders_cancellation_table.sql     the ledger's columns; run once
logs/                                           reconcile-<stamp>.log and .csv
requirements.txt
.github/workflows/reconcile_cancellations.yml
```

This is the one script in the repository with a workflow of its own. `shipments_resolver.yml`
holds every other script, is manual only, and has `contents: read`; this one runs hourly and
commits its logs, so the two are kept apart rather than merged.

### The two vendored files

`warehouse_cancellation_api.py` and `cancellation_log.py` are copies. The originals are in
operational_tools — `scripts/process_warehouse_cancellations.py` and
`scripts/cancellation_log.py` — where the warehouse worker still reads them. Before the
move they were imported, so the two workers could not drift apart on how a CANCEL event is
built or how the ledger is written.

**Nothing enforces that now.** A change on either side has to be made on both:

| Change | Also change |
| --- | --- |
| `BRAND_TENANTS`, the brand prefix → Kibo tenant map | both copies, `process_cancellations.py`, and `shared/console.py` in applications |
| The shape of the CANCEL event (`GxoClient`) | both copies |
| Kibo auth, hosts or the cancel calls (`KiboClient`) | both copies |
| A ledger column, or how an item list is written | both copies **and** both `sql/` files |

`sql/warehouse_orders_cancellation_table.sql` is vendored for the same reason. It is
idempotent, so running either copy is safe; a new column just has to be added to both.

## Repository secrets

| Secret in this repository | Content | Reaches the worker as |
| --- | --- | --- |
| `BI_BIGQUERY_CREDS` | Service account JSON for `tlg-business-intelligence-prd` | `BI_BIGQUERY_CREDS` |
| `TIL_BIGQUERY_CREDS` | Service account JSON for `tlg-wlfs-prd` | `WLFS_BIGQUERY_CREDS` |
| `KIBO_API_CREDS` | `{"client_id": "...", "client_secret": "..."}` | `KIBO_API_CREDS` |
| `GXO_API_KEY` | The endpoint key: the raw key, or the whole `GXO_endpoint_key.json` | `GXO_API_KEY` |

`TIL_BIGQUERY_CREDS` is named differently here than in operational_tools, where
this worker came from, so the workflow maps it in its `env:` block. The worker
still reads it as `WLFS_BIGQUERY_CREDS`, which is what keeps
`warehouse_cancellation_api.py` identical to its original; renaming it in the
code would have started the drift the table below warns about.

**`GXO_API_CREDS` is a different credential in this repository and must not be
used here.** The worker needs `GXO_API_KEY`, the endpoint key.

`BI_BIGQUERY_CREDS` needs `roles/bigquery.dataEditor` on the dataset holding
`til.warehouse_orders_cancellation_table`, not read access alone: this worker writes to it.

Optional repository variables: `KIBO_TENANT_MAP`, merged over the built-in brand map, and
`GXO_URL`, to point a run at a test endpoint.

The `tlg-wlfs-prd` account is used read-only here — `prd_shipmentStatus` and `prd_orders`.
Only the BI account writes, and it needs `roles/bigquery.dataEditor` on the dataset holding
`til.warehouse_orders_cancellation_table`, not read access alone.

## The ledger

```
`tlg-business-intelligence-prd`.til.warehouse_orders_cancellation_table
```

One row per `shipment_order_number`. A shipment cancelled a second time does not get a
second row; its counter goes up, which is what the counter is for.

| Column | Written by | Meaning |
| --- | --- | --- |
| `row_insertion_date` | warehouse worker | when the row was first inserted |
| `row_last_modified_date` | both | when any column last changed |
| `shipment_order_number` | warehouse worker | the key |
| `shipment_items` | warehouse worker | the shipment's products, joined by `;` |
| `cancellation_sent_to_warehouse` | both | `true` once the GXO call went through |
| `cancellation_sent_to_warehouse_date` | both | when it was sent, or attempted |
| `cancellation_confirmed_by_warehouse` | this worker | the warehouse's CANCELLED event carries exactly these items |
| `cancellation_confirmed_by_warehouse_date` | this worker | that event's `eventTimestamp` |
| `number_of_cancellations_sent_to_warehouse` | both | `1` on the first send, `+1` on every resend |
| `cancelled_on_kibo` | this worker | the Kibo shipment is cancelled |
| `cancelled_on_kibo_date` | this worker | when that happened |
| `reassigned_on_kibo` | this worker | Kibo moved it elsewhere |
| `is_shipped` | this worker | the warehouse shipped it; the row is closed |

**This is not the older `til.orders_cancellation_table`.** That one carries its own
`reason_code` and `more_info` columns and is driven by a different path entirely. Nothing
here reads or writes it.

## What the run does

Four stages, in this order.

### 0. The monitoring table, and the shipped check

```sql
SELECT * FROM `tlg-business-intelligence-prd`.til.prd_fulfillment_monitoring_table
WHERE blocking_reason = 'Shipment cancelled on Kibo but still pending for GXO'
```

Kibo has settled these and the warehouse has not been told, and nobody uploads them — they
surface here. For each one the ledger does not already hold, Kibo's `getShipments` says
which way it was settled, the CANCEL event goes to the warehouse, and a ledger row is
written with `cancelled_on_kibo` or `reassigned_on_kibo` already true, which is why stage 3
never picks them up. A shipment Kibo shows as neither `CANCELED` nor `REASSIGNED` is
skipped and nothing is sent: the two sources disagree, and a warehouse event cannot be
taken back.

Then, before anything is done with the open rows, `prd_shipmentStatus` is asked which of
them have a `SHIPPED` event. Each one gets `is_shipped = true` and that is the end of the
row: the goods have left, so there is nothing to confirm, nothing worth resending, and
cancelling in Kibo would be wrong.

### 1. Confirm

```sql
SELECT shipmentOrderNumber, eventType, eventTimestamp, requestPayload
FROM `tlg-wlfs-prd`.til.prd_shipmentStatus
WHERE shipmentOrderNumber IN UNNEST(@numbers)
  AND UPPER(eventType) IN ('CANCELLED', 'CANCELED')
```

A row is confirmed when one of those events carries **exactly** the items in
`shipment_items` — every item of the event in the column and every item of the column in
the event, not more and not less. A superset or a subset is about a different shipment of
the same order and confirms nothing.

Codes are compared from their third character on: the warehouse writes a product code with
two leading characters the ledger's copy does not carry, so comparing them whole would
never match. Only the spelling of each code is affected; the "not more and not less" rule
is untouched.

`cancellation_confirmed_by_warehouse_date` is the event's own `eventTimestamp`, not the
time this run noticed it.

### 2. Resend

A row still unconfirmed whose `cancellation_sent_to_warehouse_date` is at least 24 hours
old (`--resend-after-hours`) gets the same CANCEL event again, built from the same
`prd_orders` GX rows the warehouse worker uses, and on success raises its counter and
resets the date. Stage 1 runs first, so a cancellation the warehouse acknowledged in the
meantime is never sent twice.

**The resend is a real cancellation.** The warehouse has no idea it has seen the event
before; it is a fresh CANCEL for a shipment it may already have stopped. That is
deliberate — the event is the only way to ask again — and it is why the threshold is a day
and not an hour.

### 3. Cancel in Kibo

```
`tlg-wlfs-prd`.til.prd_orders   shipmentOrderNumber -> orderNumber
GET /api/commerce/shipments?filter=externalOrderId=={orderNumber}
PUT /api/commerce/shipments/{shipmentNumber}/canceled
```

Of the shipments that come back, only the ones whose `shipmentStatus` is `READY`,
`BACKORDER` or `CUSTOMER_CARE` (`--cancel-target-statuses`) are cancelled, and by default
only those carrying exactly the row's `shipment_items`.

**Why the items and not the number.** The `shipmentOrderNumber` does not identify one
shipment, in either shape the data comes in: the Farfetch orders repeat it verbatim across
every generation, so matching on the number matches all of them; elsewhere the live
generation carries a later letter in 6th position, so matching on the row's own number
matches nothing. The items survive the reassignment either way.
`--require-shipment-order-number` matches on the number instead, and `--no-item-match`
drops the gate and cancels every shipment of the order in one of those statuses. Neither
is the default, and both are worth thinking twice about.

**Where a shipment keeps its items.** Kibo empties `items` when it hands the goods to the
next generation and moves them to `reassignedItems`. The gate reads `items` first and falls
back to `reassignedItems` / `canceledItems`, so a shipment parked in `CUSTOMER_CARE` with
its items already moved is still matched; its reassigned ancestors are already ruled out by
the status filter. The ledger's `shipment_items` is written from `items` only, with no
fallback.

A row whose `shipment_items` is empty is skipped rather than guessed at.

## Using it

The workflow runs **hourly** and on demand from
`Actions → Reconcile cancellations → Run workflow`, where every stage can be skipped and
every threshold changed for one run. A dry run resolves and reports and writes nothing,
anywhere.

Each run leaves `logs/reconcile-<stamp>.log` and `.csv`, one line per row, commits them,
and also uploads them as a run artifact. The job stays green even when a row fails, so one
bad shipment does not look like a broken workflow.

**The logs moved with the script.** In operational_tools they were written to
`warehouse/logs/`, which is where the log viewer in the applications repository reads them.
That viewer will keep showing the old runs and will not see the new ones until it is
pointed at `logs/` in this repository.

### Backfill

```bash
python reconcile_cancellations.py --backfill
```

A run of its own, over every row in the ledger rather than the open ones. It sets
`is_shipped` from `SHIPPED` events and fills empty `shipment_items` from Kibo, then stops.
It sends nothing and cancels nothing. The same thing is the `backfill` checkbox on a manual
run.

## Things worth knowing before you rely on it

- **A row with no `shipment_items` can never be confirmed**, and so is resent every day
  forever. Those rows are reported as `skipped` with that reason in stage 1; watch for
  them. They come from records whose Kibo read failed when the warehouse worker wrote them.
- **The brand's Kibo site matters as much as its tenant.** A wrong `x-vol-site` scopes the
  query to a site holding none of the order's shipments, and Kibo answers `200` with an
  empty page — which reads exactly like "this order has no shipments".
  `BRAND_KIBO_SITES` in `reconcile_cancellations.py` is the authority.
- **`cancelled_on_kibo` is set once per row, not once per shipment.** When the item gate
  matches two shipments of the same order, both are cancelled and the one row is flagged.
- **Anything else that cancels the same shipments in Kibo will race this.** Whichever gets
  there first cancels; the other finds the shipment already `CANCELED` and skips it.
  Nothing is cancelled twice, but the two logs will disagree about who did what, and only
  this ledger will show `cancelled_on_kibo = true`. If that happens, pick one owner of
  stage 3 and switch the other off (`--skip-kibo` here).

## Local run

```bash
pip install -r requirements.txt
export BI_BIGQUERY_CREDS="$(cat bi-service-account.json)"
export WLFS_BIGQUERY_CREDS="$(cat wlfs-service-account.json)"
export KIBO_API_CREDS='{"client_id":"...","client_secret":"..."}'
export GXO_API_KEY="$(cat GXO_endpoint_key.json)"
python reconcile_cancellations.py --dry-run
```

Useful flags: `--dry-run`, `--limit N`, `--resend-after-hours`, `--cancel-target-statuses`,
`--no-item-match`, `--require-shipment-order-number`, `--skip-monitoring`, `--skip-picked`,
`--skip-shipped`, `--skip-confirm`, `--skip-resend`, `--skip-kibo`, `--backfill`,
`--kibo-reason-code`, `--kibo-more-info`, `--host`, `--tenant-map`, `--default-tenant-id`,
`--default-site-id`, `--log-dir`.
