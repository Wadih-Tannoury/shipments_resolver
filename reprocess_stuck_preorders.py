"""
Flag stuck preorder shipments for reprocessing.

A preorder shipment that was reassigned to GXO can sit on "Validate Items In Stock"
forever: the PICKED event never arrives, so nothing moves it on. This script finds
those shipments and flags their creation event to be sent again.

Pipeline
--------
1. Read the candidates from BigQuery (BI project):
       `tlg-business-intelligence-prd`.til.oms_active_shipments
   keeping only shipmentStatus = 'READY' and
   fulfillmentStatus = 'Validate Items In Stock', with the tenant_id and site_id
   of each row. The shipment_json column holds the Kibo shipment, so the fulfilment
   location (%GX%) and the preorder flag are read from it here too, which keeps the
   Kibo calls in step 3 down to the rows that can still qualify.
2. Drop the ones that already carry a PICKED event in
   `tlg-wlfs-prd`.til.prd_shipmentStatus.
3. Kibo gate - GET /api/commerce/shipments?filter=externalOrderId=={externalOrderId}
   and keep the shipment only when ALL THREE of these hold:
       * activeTaskName           == Validate Items In Stock
       * fulfillmentLocationCode  LIKE %GX%
       * at least one line item carries data.preorder == "true"
4. Age gate - read lastModifiedDate from `tlg-wlfs-prd`.til.prd_shipmentCreation and
   keep the shipment only when it is older than 24 WORKING hours. Working hours run
   around the clock Monday to Friday and stop over the weekend, so 24 working hours
   is 24 elapsed hours with Saturday and Sunday not counted.
5. Set toBeReprocessed = TRUE on those prd_shipmentCreation rows, which is what makes
   the creation event be sent again.

Nothing is written to Kibo: step 5 is the only write, and --dry-run skips it.

Credentials are read from the local files below, or from the environment variables
BI_BIGQUERY_CREDS / TIL_BIGQUERY_CREDS / KIBO_API_CREDS when those are set (so the
same file runs unchanged in GitHub Actions).

Usage
-----
    python reprocess_stuck_preorders.py --dry-run --limit 5
    python reprocess_stuck_preorders.py --dry-run
    python reprocess_stuck_preorders.py
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import re
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import requests
from google.cloud import bigquery
from google.oauth2 import service_account


# ---------------------------------------------------------------------------
# Configuration - adjust paths as needed
# ---------------------------------------------------------------------------

BI_PROJECT = "tlg-business-intelligence-prd"
BI_DATASET = "til"
BI_TABLE = "oms_active_shipments"

WLFS_PROJECT = "tlg-wlfs-prd"
WLFS_DATASET = "til"
SHIPMENT_STATUS_TABLE = "prd_shipmentStatus"
SHIPMENT_CREATION_TABLE = "prd_shipmentCreation"

BI_CREDS_FILE = (
    r"C:\Users\WadihTannoury\OneDrive - The Level Group"
    r"\API keys and credentials\tlg-business-intelligence-prd"
    r"\service account API credentials.txt"
)

TIL_CREDS_FILE = (
    r"C:\Users\WadihTannoury\OneDrive - The Level Group"
    r"\API keys and credentials\tlg-wlfs-prd"
    r"\service account API credentials.txt"
)

# Kibo OAuth credentials: {"client_id": "...", "client_secret": "..."}
KIBO_CREDS_FILE = (
    r"C:\Users\WadihTannoury\OneDrive - The Level Group"
    r"\API keys and credentials\Kibo"
    r"\kibo_API_credentials.json"
)

# Kibo
DEFAULT_HOST = "tp3.mozu.com"
DEFAULT_AUTH_URL = "https://home.mozu.com/api/platform/applications/authtickets/oauth"
SHIPMENTS_FILTER_TEMPLATE = "externalOrderId=={value}"
DEFAULT_PAGE_SIZE = 200

# The filters
DEFAULT_SHIPMENT_PATTERN = "%"                # every active shipment order number
DEFAULT_ACTIVE_TASK = "Validate Items In Stock"
DEFAULT_LOCATION_PATTERN = "%GX%"             # GXO fulfilment locations
DEFAULT_OMS_STATUS = "READY"                  # oms_active_shipments.shipmentStatus
DEFAULT_FULFILLMENT_STATUS = "Validate Items In Stock"   # oms_active_shipments.fulfillmentStatus
DEFAULT_MIN_WORKING_HOURS = 24.0

PICKED_EVENT_TYPE = "PICKED"

BQ_SCOPES = ["https://www.googleapis.com/auth/bigquery"]
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

# Where the fulfilment location can sit on a Kibo shipment.
FULFILLMENT_LOCATION_KEYS = (
    "fulfillmentLocationCode", "assignedLocationCode", "fulfillmentLocation",
    "locationCode", "locationName",
)

# A preorder line item carries data.preorder = "true" (a string, not a boolean).
PREORDER_KEY = "preorder"
TRUE_STRINGS = {"TRUE", "T", "1", "Y", "YES"}

# Candidate column names, resolved case-insensitively against the real schema.
SHIPMENT_NUMBER_CANDIDATES = ("shipmentOrderNumber", "shipment_order_number")
TENANT_CANDIDATES = ("tenant_id", "tenantId")
SITE_CANDIDATES = ("site_id", "siteId")
OMS_STATUS_CANDIDATES = ("shipmentStatus", "shipment_status", "status")
FULFILLMENT_STATUS_CANDIDATES = ("fulfillmentStatus", "fulfillment_status")
SHIPMENT_JSON_CANDIDATES = ("shipment_json", "shipmentJson", "shipment_payload")
LAST_MODIFIED_CANDIDATES = (
    "lastModifiedDate", "last_modified_date", "lastModifieddate", "lastmodifieddate",
)
REPROCESS_CANDIDATES = ("toBeReprocessed", "to_be_reprocessed", "tobereprocessed")

# shipmentOrderNumber -> externalOrderId: the 6th character becomes a hyphen,
# except for the exception tags, which are already in their external form.
EXTERNAL_ORDER_ID_POSITION = 6
EXTERNAL_ORDER_ID_CHARACTER = "-"
ORDER_ID_EXCEPTION_TAGS = ("EUF", "USF", "FF-")

CSV_FIELDS = [
    "shipment_order_number", "external_order_id", "tenant_id", "site_id",
    "kibo_shipment_number", "active_task", "fulfillment_location_code", "is_preorder",
    "oms_shipment_status", "oms_fulfillment_status", "last_modified_date", "working_hours_elapsed",
    "action", "flagged", "error",
]


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def log(message: str) -> None:
    print(message, flush=True)


def warn(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def fail(message: str, exit_code: int = 1) -> None:
    print(f"ERROR: {message}", file=sys.stderr, flush=True)
    raise SystemExit(exit_code)


def clean(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def excerpt_of(response: Any, max_chars: int = 300) -> str:
    text = getattr(response, "text", "") or ""
    return re.sub(r"\s+", " ", text).strip()[:max_chars]


def retry_sleep_seconds(attempt: int, response: Optional[Any] = None) -> float:
    if response is not None:
        retry_after = getattr(response, "headers", {}).get("Retry-After")
        if retry_after:
            try:
                return min(60.0, max(0.0, float(retry_after)))
            except ValueError:
                pass
    return min(30.0, (2 ** (attempt - 1)) + random.random())


def chunked(items: Sequence[str], size: int) -> Iterable[List[str]]:
    for start in range(0, len(items), size):
        yield list(items[start:start + size])


def dedupe(items: Iterable[str]) -> List[str]:
    seen: set[str] = set()
    result: List[str] = []
    for item in items:
        if item and item not in seen:
            seen.add(item)
            result.append(item)
    return result


def iter_values(node: Any, key: str) -> Iterable[Any]:
    """Every value stored under `key` anywhere in a nested structure."""
    if isinstance(node, dict):
        for name, value in node.items():
            if name == key:
                yield value
            yield from iter_values(value, key)
    elif isinstance(node, list):
        for item in node:
            yield from iter_values(item, key)


def like_to_regex(pattern: str) -> re.Pattern[str]:
    """Turn a SQL LIKE pattern ('%GX%') into a case-insensitive regex."""
    parts = [re.escape(piece).replace("_", ".") for piece in pattern.split("%")]
    return re.compile("^" + ".*".join(parts) + "$", re.IGNORECASE)


def is_true(value: Any) -> bool:
    """Whether a BigQuery or JSON value means true, string forms included."""
    if isinstance(value, bool):
        return value
    return clean(value).upper() in TRUE_STRINGS


# ---------------------------------------------------------------------------
# Working hours
# ---------------------------------------------------------------------------

def working_hours_between(start: datetime, end: datetime) -> float:
    """
    Hours between two instants, counting Monday to Friday only.

    The clock runs around the whole weekday and stops at midnight on Saturday, so a
    Friday 18:00 event reaches 24 working hours at Monday 18:00. Both instants are
    read in UTC, which is how BigQuery stores them.
    """
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    start = start.astimezone(timezone.utc)
    end = end.astimezone(timezone.utc)
    if end <= start:
        return 0.0

    total = 0.0
    cursor = start
    while cursor < end:
        midnight = cursor.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        slice_end = min(end, midnight)
        if cursor.weekday() < 5:  # Monday = 0 ... Friday = 4
            total += (slice_end - cursor).total_seconds() / 3600.0
        cursor = slice_end
    return total


# ---------------------------------------------------------------------------
# Credentials
# ---------------------------------------------------------------------------

def load_json_credentials(env_name: str, file_path: str, what: str) -> Dict[str, Any]:
    """Credentials from the environment variable when it is set, otherwise from disk."""
    raw = os.environ.get(env_name, "").strip()
    source = f"environment variable {env_name}"
    if not raw:
        path = Path(file_path)
        if not path.is_file():
            fail(f"{what}: neither {env_name} nor the file {file_path} is available.")
        raw = path.read_text(encoding="utf-8")
        source = file_path
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        fail(f"{what}: {source} does not contain valid JSON: {exc}")
    if not isinstance(data, dict):
        fail(f"{what}: {source} must contain a JSON object.")
    return data


def get_bq_client(creds: Dict[str, Any], expected_project: str) -> bigquery.Client:
    for key in ("type", "project_id", "private_key", "client_email"):
        if not creds.get(key):
            fail(f"The service account for {expected_project} is missing the '{key}' field.")
    project = clean(creds.get("project_id")) or expected_project
    if project != expected_project:
        warn(f"Service account project is '{project}', expected '{expected_project}'. Using '{project}'.")
    credentials = service_account.Credentials.from_service_account_info(creds, scopes=BQ_SCOPES)
    return bigquery.Client(project=project, credentials=credentials)


# ---------------------------------------------------------------------------
# BigQuery schema helpers
# ---------------------------------------------------------------------------

def table_columns(client: bigquery.Client, project: str, dataset: str, table: str) -> Dict[str, str]:
    """Return {lowercase column name: real column name}."""
    sql = (
        f"SELECT column_name FROM `{project}.{dataset}.INFORMATION_SCHEMA.COLUMNS` "
        "WHERE table_name = @table_name"
    )
    job = client.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("table_name", "STRING", table)]
        ),
    )
    columns = {clean(row["column_name"]).lower(): clean(row["column_name"]) for row in job.result()}
    if not columns:
        fail(f"Table `{project}.{dataset}.{table}` was not found or has no columns "
             f"visible to this service account.")
    return columns


def resolve_column(
    columns: Dict[str, str], candidates: Sequence[str], where: str, required: bool = True
) -> str:
    for candidate in candidates:
        real = columns.get(candidate.lower())
        if real:
            return real
    if required:
        fail(f"None of the columns {list(candidates)} exist in {where}. "
             f"Found: {sorted(columns.values())}")
    return ""


# ---------------------------------------------------------------------------
# shipmentOrderNumber -> order id
# ---------------------------------------------------------------------------

def external_order_id_of(shipment_order_number: str) -> str:
    """
    'DJ-GLA1300463359004' -> 'DJ-GL-1300463359004'.

    The 6th character is the generation letter and the externalOrderId carries a
    hyphen there instead. Numbers tagged EUF / USF / FF- are already external.
    """
    value = clean(shipment_order_number)
    if any(tag in value for tag in ORDER_ID_EXCEPTION_TAGS):
        return value
    if len(value) < EXTERNAL_ORDER_ID_POSITION:
        return value
    index = EXTERNAL_ORDER_ID_POSITION - 1
    return value[:index] + EXTERNAL_ORDER_ID_CHARACTER + value[index + 1:]


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class Row:
    shipment_order_number: str
    tenant_id: str = ""
    site_id: str = ""
    oms_shipment_status: str = ""
    oms_fulfillment_status: str = ""
    external_order_id: str = ""
    kibo_shipment_number: str = ""
    active_task: str = ""
    fulfillment_location_code: str = ""
    is_preorder: bool = False
    last_modified_date: str = ""
    working_hours_elapsed: float = 0.0
    action: str = ""
    flagged: bool = False
    error: str = ""


@dataclass
class CreationRow:
    """One prd_shipmentCreation row, as the age gate reads it."""
    shipment_order_number: str
    last_modified: Optional[datetime] = None
    already_flagged: bool = False
    working_hours: float = 0.0
    fields: Dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# BigQuery queries
# ---------------------------------------------------------------------------

def fetch_candidates(
    client: bigquery.Client, pattern: str, oms_status: str, fulfillment_status: str,
    location_pattern: str, require_preorder: bool, use_json_prefilter: bool,
    limit: int, only_numbers: Sequence[str],
) -> List[Row]:
    """
    The active shipments to examine, from oms_active_shipments.

    Every filter that can run here does, because step 3 costs one HTTP call per row
    that reaches it. Besides the two status columns, the shipment_json column holds
    the Kibo shipment, so the fulfilment location and the preorder flag are read
    straight out of it rather than one GET at a time.

    The Kibo gate in step 3 still re-checks all of this against the live shipment:
    shipment_json is a snapshot and can be behind, so it narrows the set but does not
    decide it.
    """
    where = f"`{BI_PROJECT}.{BI_DATASET}.{BI_TABLE}`"
    columns = table_columns(client, BI_PROJECT, BI_DATASET, BI_TABLE)
    number_col = resolve_column(columns, SHIPMENT_NUMBER_CANDIDATES, where)
    tenant_col = resolve_column(columns, TENANT_CANDIDATES, where)
    site_col = resolve_column(columns, SITE_CANDIDATES, where)
    status_col = resolve_column(columns, OMS_STATUS_CANDIDATES, where, required=bool(oms_status))
    fulfillment_col = resolve_column(
        columns, FULFILLMENT_STATUS_CANDIDATES, where, required=bool(fulfillment_status)
    )
    json_col = resolve_column(columns, SHIPMENT_JSON_CANDIDATES, where, required=False)
    if use_json_prefilter and not json_col:
        warn(f"  No {list(SHIPMENT_JSON_CANDIDATES)} column in {BI_TABLE}; the location "
             "and preorder conditions are left to the Kibo gate in step 3.")

    filters = [
        f"`{number_col}` IS NOT NULL",
        f"TRIM(CAST(`{number_col}` AS STRING)) != ''",
        f"UPPER(CAST(`{number_col}` AS STRING)) LIKE UPPER(@pattern)",
    ]
    params: List[Any] = [bigquery.ScalarQueryParameter("pattern", "STRING", pattern)]
    if oms_status:
        filters.append(f"UPPER(TRIM(CAST(`{status_col}` AS STRING))) = UPPER(@oms_status)")
        params.append(bigquery.ScalarQueryParameter("oms_status", "STRING", oms_status))
    if fulfillment_status:
        filters.append(
            f"UPPER(TRIM(CAST(`{fulfillment_col}` AS STRING))) = UPPER(@fulfillment_status)"
        )
        params.append(
            bigquery.ScalarQueryParameter("fulfillment_status", "STRING", fulfillment_status)
        )
    if use_json_prefilter and json_col:
        # JSON_VALUE and JSON_QUERY_ARRAY read a STRING column as well as a JSON one.
        if location_pattern:
            filters.append(f"""UPPER(COALESCE(
                JSON_VALUE(`{json_col}`, '$.fulfillmentLocationCode'),
                JSON_VALUE(`{json_col}`, '$.assignedLocationCode'),
                ''
            )) LIKE UPPER(@location_pattern)""")
            params.append(
                bigquery.ScalarQueryParameter("location_pattern", "STRING", location_pattern)
            )
        if require_preorder:
            # items[] only, never reassignedItems[]: an item that was reassigned away
            # must not keep its old shipment in the set.
            filters.append(f"""EXISTS (
                SELECT 1
                FROM UNNEST(JSON_QUERY_ARRAY(`{json_col}`, '$.items')) AS line_item
                WHERE LOWER(IFNULL(JSON_VALUE(line_item, '$.data.preorder'), '')) = 'true'
            )""")
    if only_numbers:
        filters.append(f"CAST(`{number_col}` AS STRING) IN UNNEST(@only_numbers)")
        params.append(bigquery.ArrayQueryParameter("only_numbers", "STRING", list(only_numbers)))

    status_select = f"CAST(`{status_col}` AS STRING)" if status_col else "CAST(NULL AS STRING)"
    fulfillment_select = (
        f"CAST(`{fulfillment_col}` AS STRING)" if fulfillment_col else "CAST(NULL AS STRING)"
    )
    sql = f"""
        SELECT DISTINCT
            CAST(`{number_col}` AS STRING) AS shipment_order_number,
            CAST(`{tenant_col}` AS STRING) AS tenant_id,
            CAST(`{site_col}`   AS STRING) AS site_id,
            {status_select} AS oms_shipment_status,
            {fulfillment_select} AS oms_fulfillment_status
        FROM {where}
        WHERE {' AND '.join(filters)}
        ORDER BY shipment_order_number
    """
    if limit > 0:
        sql += f"\n        LIMIT {int(limit)}"

    job = client.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params))
    rows: List[Row] = []
    seen: set[str] = set()
    for record in job.result():
        number = clean(record["shipment_order_number"])
        tenant = clean(record["tenant_id"])
        if not number or number in seen:
            continue
        if not tenant:
            warn(f"  {number}: no tenant_id in {BI_TABLE}, skipping.")
            continue
        seen.add(number)
        rows.append(Row(
            shipment_order_number=number,
            tenant_id=tenant,
            site_id=clean(record["site_id"]),
            oms_shipment_status=clean(record["oms_shipment_status"]),
            oms_fulfillment_status=clean(record["oms_fulfillment_status"]),
        ))
    return rows


def fetch_already_picked(
    client: bigquery.Client, numbers: Sequence[str], batch_size: int
) -> set[str]:
    """The shipment order numbers that already carry a PICKED event."""
    sql = f"""
        SELECT DISTINCT shipmentOrderNumber
        FROM `{WLFS_PROJECT}.{WLFS_DATASET}.{SHIPMENT_STATUS_TABLE}`
        WHERE eventType = @event_type
          AND shipmentOrderNumber IN UNNEST(@sons)
    """
    found: set[str] = set()
    for batch in chunked(numbers, batch_size):
        job = client.query(
            sql,
            job_config=bigquery.QueryJobConfig(query_parameters=[
                bigquery.ScalarQueryParameter("event_type", "STRING", PICKED_EVENT_TYPE),
                bigquery.ArrayQueryParameter("sons", "STRING", batch),
            ]),
        )
        for row in job.result():
            number = clean(row["shipmentOrderNumber"])
            if number:
                found.add(number)
    return found


def creation_columns(client: bigquery.Client) -> Dict[str, str]:
    """The prd_shipmentCreation columns the age gate and the update need."""
    where = f"`{WLFS_PROJECT}.{WLFS_DATASET}.{SHIPMENT_CREATION_TABLE}`"
    columns = table_columns(client, WLFS_PROJECT, WLFS_DATASET, SHIPMENT_CREATION_TABLE)
    return {
        "number": resolve_column(columns, SHIPMENT_NUMBER_CANDIDATES, where),
        "last_modified": resolve_column(columns, LAST_MODIFIED_CANDIDATES, where),
        "reprocess": resolve_column(columns, REPROCESS_CANDIDATES, where),
    }


def fetch_creation_rows(
    client: bigquery.Client, columns: Dict[str, str], numbers: Sequence[str], batch_size: int,
) -> Dict[str, CreationRow]:
    """
    The most recent prd_shipmentCreation row of each shipment order number.

    A shipment can have several creation rows (the original send and its retries); the
    latest lastModifiedDate is the one the age gate has to judge, because an earlier
    one would make an already-retried shipment look stale.
    """
    table = f"`{WLFS_PROJECT}.{WLFS_DATASET}.{SHIPMENT_CREATION_TABLE}`"
    sql = f"""
        SELECT
            CAST(`{columns['number']}` AS STRING) AS shipment_order_number,
            MAX(`{columns['last_modified']}`) AS last_modified,
            LOGICAL_OR(IFNULL(CAST(`{columns['reprocess']}` AS BOOL), FALSE)) AS already_flagged
        FROM {table}
        WHERE CAST(`{columns['number']}` AS STRING) IN UNNEST(@sons)
        GROUP BY shipment_order_number
    """
    found: Dict[str, CreationRow] = {}
    for batch in chunked(numbers, batch_size):
        job = client.query(
            sql,
            job_config=bigquery.QueryJobConfig(query_parameters=[
                bigquery.ArrayQueryParameter("sons", "STRING", batch),
            ]),
        )
        for record in job.result():
            number = clean(record["shipment_order_number"])
            if not number:
                continue
            value = record["last_modified"]
            moment: Optional[datetime] = None
            if isinstance(value, datetime):
                moment = value
            elif value is not None:
                try:
                    moment = datetime.fromisoformat(clean(value).replace("Z", "+00:00"))
                except ValueError:
                    moment = None
            found[number] = CreationRow(
                shipment_order_number=number,
                last_modified=moment,
                already_flagged=is_true(record["already_flagged"]),
            )
    return found


def flag_to_be_reprocessed(
    client: bigquery.Client, columns: Dict[str, str], numbers: Sequence[str], batch_size: int,
) -> Tuple[int, str]:
    """
    Set toBeReprocessed = TRUE on the prd_shipmentCreation rows of these shipments.

    Returns (rows updated, error).
    """
    table = f"`{WLFS_PROJECT}.{WLFS_DATASET}.{SHIPMENT_CREATION_TABLE}`"
    sql = f"""
        UPDATE {table}
        SET `{columns['reprocess']}` = TRUE
        WHERE CAST(`{columns['number']}` AS STRING) IN UNNEST(@sons)
    """
    updated = 0
    for batch in chunked(numbers, batch_size):
        try:
            job = client.query(
                sql,
                job_config=bigquery.QueryJobConfig(query_parameters=[
                    bigquery.ArrayQueryParameter("sons", "STRING", batch),
                ]),
            )
            job.result()
        except Exception as exc:  # noqa: BLE001 - the message goes to the report
            return updated, re.sub(r"\s+", " ", str(exc))[:500]
        updated += int(job.num_dml_affected_rows or 0)
    return updated, ""


# ---------------------------------------------------------------------------
# Kibo
# ---------------------------------------------------------------------------

class KiboClient:
    """Just enough of the Kibo Shipment API to read an order's shipments."""

    def __init__(self, credentials: Dict[str, str], auth_url: str, host: str, timeout: float) -> None:
        self.credentials = credentials
        self.auth_url = auth_url
        self.host = host
        self.timeout = timeout
        self.session = requests.Session()
        self._tokens: Dict[str, Tuple[str, float]] = {}

    def token_for_tenant(self, tenant_id: str, force_refresh: bool = False) -> str:
        cached = self._tokens.get(tenant_id)
        if cached and not force_refresh and time.time() < cached[1]:
            return cached[0]

        response = self.session.post(
            self.auth_url,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Cache-Control": "no-cache",
                "x-vol-tenant": tenant_id,
            },
            json={
                "grant_type": "client_credentials",
                "client_id": self.credentials["client_id"],
                "client_secret": self.credentials["client_secret"],
            },
            timeout=self.timeout,
        )
        if not (200 <= response.status_code < 300):
            fail(f"Kibo authentication failed for tenant {tenant_id} "
                 f"(HTTP {response.status_code}): {excerpt_of(response)}")
        try:
            data = response.json()
        except ValueError:
            fail("The Kibo authentication response was not JSON.")
            return ""

        token = clean(data.get("access_token") or data.get("accessToken") or data.get("token"))
        if not token:
            fail(f"No access token in the Kibo authentication response for tenant {tenant_id}.")

        try:
            expires_in = float(data.get("expires_in", data.get("expiresIn", 600)))
        except (TypeError, ValueError):
            expires_in = 600.0
        if expires_in > 86400:  # milliseconds
            expires_in /= 1000.0
        expires_in = max(60.0, expires_in)
        margin = min(60.0, max(5.0, expires_in * 0.10))
        self._tokens[tenant_id] = (token, time.time() + expires_in - margin)
        return token

    def get_shipments_by_external_order_id(
        self, tenant_id: str, external_order_id: str, max_retries: int, page_size: int,
    ) -> Tuple[List[Dict[str, Any]], str]:
        """
        Every shipment of one order.

            GET /api/commerce/shipments?filter=externalOrderId=={externalOrderId}

        No x-vol-site header is sent: the site scopes the query, so a site that does not
        hold the order's shipments answers 200 with an empty page, which cannot be told
        apart from an order with no shipments.
        """
        url = f"https://t{tenant_id}.{self.host}/api/commerce/shipments"
        shipments: List[Dict[str, Any]] = []
        page = 0
        while True:
            response, error = self._request(
                "GET", url, tenant_id, max_retries,
                params={
                    "filter": SHIPMENTS_FILTER_TEMPLATE.format(value=external_order_id),
                    "pageSize": int(page_size),
                    "page": page,
                },
            )
            if response is None:
                return shipments, error
            if not (200 <= response.status_code < 300):
                return shipments, f"HTTP {response.status_code}: {excerpt_of(response)}"
            try:
                payload = response.json()
            except ValueError:
                return shipments, "The shipments response was not JSON."

            batch = shipments_in_response(payload)
            shipments.extend(batch)

            page_info = payload.get("page") if isinstance(payload, dict) else None
            total_pages = 0
            if isinstance(page_info, dict):
                try:
                    total_pages = int(page_info.get("totalPages") or 0)
                except (TypeError, ValueError):
                    total_pages = 0
            page += 1
            if not batch or total_pages <= page:
                break
        return shipments, ""

    def _request(
        self, method: str, url: str, tenant_id: str, max_retries: int,
        params: Optional[Dict[str, Any]] = None,
    ) -> Tuple[Optional[Any], str]:
        last_error = ""
        for attempt in range(1, max_retries + 1):
            try:
                response = self.session.request(
                    method, url,
                    headers={
                        "Accept": "application/json",
                        "Content-Type": "application/json",
                        "Authorization": f"Bearer {self.token_for_tenant(tenant_id)}",
                        "x-vol-tenant": tenant_id,
                    },
                    params=params,
                    timeout=self.timeout,
                )
            except requests.RequestException as exc:
                last_error = str(exc)
                if attempt < max_retries:
                    time.sleep(retry_sleep_seconds(attempt))
                    continue
                return None, last_error

            if response.status_code == 401 and attempt < max_retries:
                self.token_for_tenant(tenant_id, force_refresh=True)
                time.sleep(retry_sleep_seconds(attempt, response))
                continue
            if response.status_code in RETRYABLE_STATUS_CODES and attempt < max_retries:
                time.sleep(retry_sleep_seconds(attempt, response))
                continue
            return response, ""
        return None, last_error or "Unknown error"


def shipments_in_response(payload: Any) -> List[Dict[str, Any]]:
    """
    The shipments of a getShipments response.

    The Shipment API answers with HAL, so the list sits under _embedded.shipments and
    NOT at the top level. The flatter shapes are kept as fallbacks.
    """
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if not isinstance(payload, dict):
        return []
    embedded = payload.get("_embedded")
    if isinstance(embedded, dict):
        for key in ("shipments", "items"):
            value = embedded.get(key)
            if isinstance(value, list):
                return [item for item in value if isinstance(item, dict)]
    for key in ("shipments", "items"):
        value = payload.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
    return []


# ---------------------------------------------------------------------------
# The Kibo conditions
# ---------------------------------------------------------------------------

def shipment_order_number_of(shipment: Dict[str, Any]) -> str:
    """The shipmentOrderNumber a Kibo shipment carries, top level or under data."""
    for value in iter_values(shipment, "shipmentOrderNumber"):
        text = clean(value)
        if text:
            return text
    return ""


def shipment_active_task(shipment: Dict[str, Any]) -> str:
    """workflowState.activeTaskName, or the active entry of the task list."""
    for value in iter_values(shipment, "activeTaskName"):
        text = clean(value)
        if text:
            return text
    for task_list in iter_values(shipment, "taskList"):
        if not isinstance(task_list, list):
            continue
        for task in task_list:
            if isinstance(task, dict) and task.get("active") and not task.get("completed"):
                text = clean(task.get("name"))
                if text:
                    return text
    return ""


def shipment_fulfillment_location(shipment: Dict[str, Any]) -> str:
    """The fulfilment location code, the top level first."""
    for key in FULFILLMENT_LOCATION_KEYS:
        value = clean(shipment.get(key))
        if value:
            return value
    for key in FULFILLMENT_LOCATION_KEYS:
        for value in iter_values(shipment, key):
            text = clean(value)
            if text:
                return text
    return ""


def shipment_items(shipment: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The line items of a Kibo shipment."""
    items = shipment.get("items")
    if isinstance(items, list):
        return [item for item in items if isinstance(item, dict)]
    return []


def shipment_is_preorder(shipment: Dict[str, Any]) -> bool:
    """
    Whether any line item of this shipment is a preorder.

    The flag sits on the item as data.preorder and Kibo stores it as the string
    "true", so the boolean form is accepted too rather than relied upon. Only the
    shipment's own items are read, so a preorder item that was reassigned away does
    not drag its old shipment in.
    """
    for item in shipment_items(shipment):
        data = item.get("data")
        if isinstance(data, dict) and is_true(data.get(PREORDER_KEY)):
            return True
    return False


def shipment_kibo_number(shipment: Dict[str, Any]) -> str:
    """The Kibo shipmentNumber (326277)."""
    value = shipment.get("shipmentNumber")
    text = clean(value)
    if text:
        return text
    for found in iter_values(shipment, "shipmentNumber"):
        text = clean(found)
        if text:
            return text
    return ""


def shipment_matches(
    shipment: Dict[str, Any], active_task: str, location_regex: re.Pattern[str],
    require_preorder: bool,
) -> Tuple[bool, str, Dict[str, Any]]:
    """Whether one Kibo shipment is a stuck preorder at GXO, and why not."""
    task = shipment_active_task(shipment)
    location = shipment_fulfillment_location(shipment)
    preorder = shipment_is_preorder(shipment)
    seen: Dict[str, Any] = {
        "active_task": task,
        "fulfillment_location_code": location,
        "is_preorder": preorder,
        "kibo_shipment_number": shipment_kibo_number(shipment),
    }

    if active_task and task.upper() != active_task.upper():
        return False, f"active task is '{task or '-'}', not '{active_task}'", seen
    if not location_regex.match(location):
        return False, f"fulfillmentLocationCode '{location or '-'}' does not match the pattern", seen
    if require_preorder and not preorder:
        return False, "no line item carries data.preorder = true", seen
    return True, "", seen


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

def write_csv(path: Path, rows: Sequence[Row]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            record = asdict(row)
            writer.writerow({key: record.get(key, "") for key in CSV_FIELDS})


def write_job_summary(
    rows: Sequence[Row], candidates_read: int, updated: int, update_error: str,
    min_working_hours: float, dry_run: bool,
) -> None:
    """Condensed report for the Actions job summary."""
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    eligible = [r for r in rows if r.action == "flagged"]
    too_recent = [r for r in rows if r.action == "too_recent"]
    no_creation = [r for r in rows if r.action == "no_creation_row"]
    already = [r for r in rows if r.action == "already_flagged"]
    failed = [r for r in rows if r.error]
    lines = [
        "## Reprocess stuck preorder shipments",
        "",
        f"- Mode: **{'dry run' if dry_run else 'live'}**",
        f"- Candidates read from {BI_TABLE}: **{candidates_read}**",
        f"- Passed the Kibo gate (task, location, preorder): "
        f"**{len(eligible) + len(too_recent) + len(no_creation) + len(already)}**",
        f"- Younger than {min_working_hours:g} working hours, left alone: **{len(too_recent)}**",
        f"- Already flagged, left alone: **{len(already)}**",
        f"- No {SHIPMENT_CREATION_TABLE} row: **{len(no_creation)}**",
        f"- To flag: **{len(eligible)}**",
        f"- Rows flagged toBeReprocessed: **{updated}**"
        + (f" (error: {update_error})" if update_error else ""),
        f"- With an error: **{len(failed)}**",
        "",
    ]
    shown = [r for r in rows if r.action and r.action != "skipped"]
    if shown:
        lines += [
            "| shipmentOrderNumber | externalOrderId | shipmentNumber | location | preorder "
            "| lastModifiedDate | working hours | action |",
            "| --- | --- | --- | --- | --- | --- | --- | --- |",
        ]
        for row in shown[:200]:
            lines.append(
                f"| {row.shipment_order_number} | {row.external_order_id or '-'} | "
                f"{row.kibo_shipment_number or '-'} | {row.fulfillment_location_code or '-'} | "
                f"{'yes' if row.is_preorder else 'no'} | {row.last_modified_date or '-'} | "
                f"{row.working_hours_elapsed:.1f} | {row.action} |"
            )
        if len(shown) > 200:
            lines.append(f"| ... | | | | | | | {len(shown) - 200} more rows in the CSV artifact |")
    with open(summary_path, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def split_numbers(raw: str) -> List[str]:
    return [item for item in re.split(r"[,\s;]+", raw.strip()) if item]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--dry-run", action="store_true",
                        help="Run every check, but do not flag anything in BigQuery.")
    # argparse expands % in help text, so every literal one is doubled.
    parser.add_argument("--shipment-pattern", default=DEFAULT_SHIPMENT_PATTERN,
                        help="SQL LIKE pattern the shipment_order_number must match in "
                             f"{BI_TABLE} (default "
                             f"'{DEFAULT_SHIPMENT_PATTERN.replace('%', '%%')}', every number).")
    parser.add_argument("--active-task", default=DEFAULT_ACTIVE_TASK,
                        help="Required activeTaskName in Kibo. Pass an empty string to disable.")
    parser.add_argument("--location-pattern", default=DEFAULT_LOCATION_PATTERN,
                        help="SQL LIKE pattern the fulfillmentLocationCode must match "
                             f"(default '{DEFAULT_LOCATION_PATTERN.replace('%', '%%')}', GXO).")
    parser.add_argument("--oms-status", default=DEFAULT_OMS_STATUS,
                        help=f"Keep only rows with this shipmentStatus in {BI_TABLE} "
                             f"(default '{DEFAULT_OMS_STATUS}', empty = no filter).")
    parser.add_argument("--fulfillment-status", default=DEFAULT_FULFILLMENT_STATUS,
                        help=f"Keep only rows with this fulfillmentStatus in {BI_TABLE} "
                             f"(default '{DEFAULT_FULFILLMENT_STATUS}', empty = no filter).")
    parser.add_argument("--min-working-hours", type=float, default=DEFAULT_MIN_WORKING_HOURS,
                        help="How old the lastModifiedDate must be, in working hours "
                             "(Monday to Friday, weekends not counted). "
                             f"Default {DEFAULT_MIN_WORKING_HOURS:g}.")
    parser.add_argument("--no-json-prefilter", action="store_true",
                        help=f"Do not read the fulfilment location and the preorder flag out "
                             f"of the {BI_TABLE} shipment_json column; leave both to the "
                             "Kibo gate. Slower, one HTTP call per candidate.")
    parser.add_argument("--no-require-preorder", action="store_true",
                        help="Do not require data.preorder = true on a line item.")
    parser.add_argument("--include-already-marked", action="store_true",
                        help="Also flag rows whose toBeReprocessed is already true.")
    parser.add_argument("--shipment-order-numbers", default="",
                        help="Optional comma or whitespace separated list to restrict the run.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Kibo host suffix.")
    parser.add_argument("--auth-url", default=DEFAULT_AUTH_URL, help="Kibo OAuth URL.")
    parser.add_argument("--page-size", type=int, default=DEFAULT_PAGE_SIZE,
                        help="pageSize sent with GET /api/commerce/shipments.")
    parser.add_argument("--batch-size", type=int, default=500,
                        help="Shipment order numbers per BigQuery query.")
    parser.add_argument("--limit", type=int, default=0,
                        help="Maximum number of candidates to read (0 = no limit).")
    parser.add_argument("--timeout", type=float, default=60.0, help="HTTP timeout in seconds.")
    parser.add_argument("--max-retries", type=int, default=3,
                        help="Maximum attempts per Kibo request.")
    parser.add_argument("--output", default="reprocess_stuck_preorders_results.csv",
                        help="Where to write the per-shipment CSV report.")
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1.")
    if args.max_retries < 1:
        parser.error("--max-retries must be at least 1.")
    if args.min_working_hours < 0:
        parser.error("--min-working-hours cannot be negative.")
    args.oms_status = args.oms_status.strip()
    args.fulfillment_status = args.fulfillment_status.strip()
    args.active_task = args.active_task.strip()
    args.host = re.sub(r"^https?://", "", args.host.strip()).split("/", 1)[0].rstrip(".")
    return args


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def main() -> int:
    args = parse_args()
    now = datetime.now(timezone.utc)
    location_regex = like_to_regex(args.location_pattern)
    require_preorder = not args.no_require_preorder

    log(f"Mode: {'DRY RUN' if args.dry_run else 'LIVE'}")
    log(f"Candidates: {BI_TABLE} where shipment_order_number LIKE '{args.shipment_pattern}'"
        + (f", shipmentStatus = '{args.oms_status}'" if args.oms_status else "")
        + (f", fulfillmentStatus = '{args.fulfillment_status}'" if args.fulfillment_status else ""))
    if not args.no_json_prefilter:
        log(f"Prefilter: {BI_TABLE}.shipment_json fulfillmentLocationCode LIKE "
            f"'{args.location_pattern}'" + (", preorder item" if require_preorder else ""))
    log(f"Kibo gate: active task = '{args.active_task or '(any)'}', "
        f"fulfillmentLocationCode LIKE '{args.location_pattern}'"
        + (", preorder item required" if require_preorder else ""))
    log(f"Age gate: {SHIPMENT_CREATION_TABLE}.lastModifiedDate older than "
        f"{args.min_working_hours:g} working hours (weekends not counted)")

    # ------------------------------------------------------------------
    # STEP 1 - candidates from oms_active_shipments
    # ------------------------------------------------------------------
    log(f"\n> Step 1: Reading active shipments from {BI_TABLE} ...")
    bi_creds = load_json_credentials("BI_BIGQUERY_CREDS", BI_CREDS_FILE, "BI BigQuery credentials")
    bi_client = get_bq_client(bi_creds, BI_PROJECT)

    rows = fetch_candidates(
        bi_client, args.shipment_pattern, args.oms_status, args.fulfillment_status,
        args.location_pattern, require_preorder, not args.no_json_prefilter,
        args.limit, split_numbers(args.shipment_order_numbers),
    )
    candidates_read = len(rows)
    log(f"  Found {candidates_read} active shipments.")
    if not rows:
        log("  Nothing to process. Exiting.")
        return 0

    by_number = {row.shipment_order_number: row for row in rows}

    # ------------------------------------------------------------------
    # STEP 2 - drop the ones already PICKED
    # ------------------------------------------------------------------
    log(f"\n> Step 2: Checking {SHIPMENT_STATUS_TABLE} for an existing PICKED event ...")
    til_creds = load_json_credentials("TIL_BIGQUERY_CREDS", TIL_CREDS_FILE, "WLFS BigQuery credentials")
    til_client = get_bq_client(til_creds, WLFS_PROJECT)

    already_picked = fetch_already_picked(
        til_client, [row.shipment_order_number for row in rows], args.batch_size
    )
    for number in already_picked:
        if number in by_number:
            by_number[number].action = "already_picked"
    remaining = [row for row in rows if row.shipment_order_number not in already_picked]
    log(f"  Excluded {len(already_picked)} already-PICKED shipments. {len(remaining)} remaining.")
    if not remaining:
        log("  Nothing left to process. Exiting.")
        write_csv(Path(args.output), rows)
        return 0

    # ------------------------------------------------------------------
    # STEP 3 - Kibo gate: task, location and preorder
    # ------------------------------------------------------------------
    log(f"\n> Step 3: Checking Kibo getShipments for {len(remaining)} shipments ...")
    kibo_creds = load_json_credentials("KIBO_API_CREDS", KIBO_CREDS_FILE, "Kibo credentials")
    if not clean(kibo_creds.get("client_id")) or not clean(kibo_creds.get("client_secret")):
        fail("The Kibo credentials must contain non-empty 'client_id' and 'client_secret'.")
    kibo = KiboClient(kibo_creds, args.auth_url, args.host, args.timeout)

    eligible: List[Row] = []
    for row in remaining:
        son = row.shipment_order_number
        row.external_order_id = external_order_id_of(son)
        shipments, error = kibo.get_shipments_by_external_order_id(
            row.tenant_id, row.external_order_id, args.max_retries, args.page_size
        )
        if error:
            row.action = "kibo_error"
            row.error = error
            warn(f"  {son}: Kibo lookup failed ({error}). Skipping.")
            continue
        if not shipments:
            row.action = "no_kibo_shipment"
            log(f"  {son}: no shipment for externalOrderId {row.external_order_id}. Skipping.")
            continue

        # The order can hold several shipments; keep the one carrying this number.
        matched = [s for s in shipments if shipment_order_number_of(s) == son]
        if not matched:
            row.action = "no_matching_shipment"
            log(f"  {son}: none of the {len(shipments)} shipments of {row.external_order_id} "
                f"carries this shipmentOrderNumber. Skipping.")
            continue

        last_reason = ""
        for shipment in matched:
            ok, reason, seen = shipment_matches(
                shipment, args.active_task, location_regex, require_preorder
            )
            row.active_task = clean(seen["active_task"])
            row.fulfillment_location_code = clean(seen["fulfillment_location_code"])
            row.is_preorder = bool(seen["is_preorder"])
            row.kibo_shipment_number = clean(seen["kibo_shipment_number"])
            if ok:
                log(f"  {son}: OK (task '{row.active_task}', "
                    f"location {row.fulfillment_location_code}, preorder)")
                eligible.append(row)
                last_reason = ""
                break
            last_reason = reason
        if last_reason:
            row.action = "kibo_gate_failed"
            row.error = last_reason
            log(f"  {son}: skipped - {last_reason}")

    log(f"  {len(eligible)} of {len(remaining)} shipments satisfy the Kibo conditions.")
    if not eligible:
        log("  Nothing left to process. Exiting.")
        write_csv(Path(args.output), rows)
        write_job_summary(rows, candidates_read, 0, "", args.min_working_hours, args.dry_run)
        return 0

    # ------------------------------------------------------------------
    # STEP 4 - age gate against prd_shipmentCreation
    # ------------------------------------------------------------------
    log(f"\n> Step 4: Reading {SHIPMENT_CREATION_TABLE}.lastModifiedDate "
        f"for {len(eligible)} shipments ...")
    columns = creation_columns(til_client)
    creation = fetch_creation_rows(
        til_client, columns, [row.shipment_order_number for row in eligible], args.batch_size
    )

    to_flag: List[Row] = []
    for row in eligible:
        record = creation.get(row.shipment_order_number)
        if record is None:
            row.action = "no_creation_row"
            row.error = f"No row in {SHIPMENT_CREATION_TABLE} for this shipmentOrderNumber."
            log(f"  {row.shipment_order_number}: no {SHIPMENT_CREATION_TABLE} row. Skipping.")
            continue
        if record.last_modified is None:
            row.action = "no_last_modified"
            row.error = "The creation row carries no lastModifiedDate."
            log(f"  {row.shipment_order_number}: no lastModifiedDate. Skipping.")
            continue

        row.last_modified_date = record.last_modified.astimezone(timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        row.working_hours_elapsed = round(working_hours_between(record.last_modified, now), 2)

        if record.already_flagged and not args.include_already_marked:
            row.action = "already_flagged"
            log(f"  {row.shipment_order_number}: toBeReprocessed is already true. Skipping.")
            continue
        if row.working_hours_elapsed < args.min_working_hours:
            row.action = "too_recent"
            log(f"  {row.shipment_order_number}: {row.working_hours_elapsed:.1f} working hours old, "
                f"under {args.min_working_hours:g}. Skipping.")
            continue

        row.action = "flagged"
        to_flag.append(row)
        log(f"  {row.shipment_order_number}: {row.working_hours_elapsed:.1f} working hours old "
            f"(last modified {row.last_modified_date}). To flag.")

    log(f"  {len(to_flag)} shipment(s) past {args.min_working_hours:g} working hours.")

    # ------------------------------------------------------------------
    # STEP 5 - set toBeReprocessed = TRUE
    # ------------------------------------------------------------------
    updated = 0
    update_error = ""
    numbers = dedupe(row.shipment_order_number for row in to_flag)

    if not numbers:
        log("\n> Nothing to flag. Done.")
    elif args.dry_run:
        log(f"\n> DRY RUN: toBeReprocessed would be set to TRUE in "
            f"{SHIPMENT_CREATION_TABLE} for {len(numbers)} shipment(s):")
        for number in numbers:
            log(f"  {number}")
        for row in to_flag:
            row.action = "would_flag"
    else:
        log(f"\n> Step 5: Flagging {len(numbers)} shipment(s) in {SHIPMENT_CREATION_TABLE} ...")
        updated, update_error = flag_to_be_reprocessed(
            til_client, columns, numbers, args.batch_size
        )
        if update_error:
            warn(f"  Could not flag the rows: {update_error}")
            for row in to_flag:
                row.action = "flag_failed"
                row.error = update_error
        else:
            for row in to_flag:
                row.flagged = True
            log(f"  Flagged toBeReprocessed = TRUE on {updated} row(s) "
                f"for {len(numbers)} shipment(s).")

    output = Path(args.output)
    write_csv(output, rows)
    log(f"\nWrote {output} ({len(rows)} rows).")
    write_job_summary(
        rows, candidates_read, updated, update_error, args.min_working_hours, args.dry_run
    )

    log(f"Done. {len(numbers)} shipment(s) eligible, {updated} row(s) flagged.")
    return 1 if update_error else 0


if __name__ == "__main__":
    raise SystemExit(main())
