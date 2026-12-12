#!/usr/bin/env python3
"""
The warehouse and Kibo client layer reconcile_cancellations.py runs on.

A vendored copy. The original lives in the **operational_tools** repository, in
scripts/process_warehouse_cancellations.py, which is still the worker that
sends the first CANCEL event when a CSV is uploaded. This file carries only the
parts the reconciliation needs: the constants, the brand/tenant map, the Kibo
client, the GXO client and the small helpers they stand on. The CSV reading,
the product gate, the duplicate guard and the processor stayed behind with the
worker.

Why a copy and not an import: the two scripts now live in different
repositories, and reconcile_cancellations.py here is otherwise standalone, like
every other script in this repository.

What that costs, and what to do about it: the CANCEL event built by GxoClient
and the Kibo calls made by KiboClient exist twice now, and nothing makes them
agree. **A change to either client in operational_tools has to be made here
too**, and the other way round. The things most worth watching:

    BRAND_TENANTS           the brand prefix -> Kibo tenant map, which is also
                            kept in step with process_cancellations.py and with
                            shared/console.py in the applications repository
    GxoClient.send          the shape of the CANCEL event the warehouse reads
    KiboClient              the auth flow, the hosts and the cancel calls
    TERMINAL_STATUSES       what counts as a shipment already settled
    DEFAULT_GXO_URL         the endpoint, and DEFAULT_KIBO_* the Kibo hosts

Everything below this docstring is the original code, unchanged.
"""
from __future__ import annotations

import json
import os
import random
import re
import sys
import ssl
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

import requests
import urllib3
from requests.adapters import HTTPAdapter
from urllib3.util.ssl_ import create_urllib3_context



# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

WLFS_PROJECT = "tlg-wlfs-prd"
WLFS_DATASET = "til"
ORDERS_TABLE = "prd_orders"
BRAND_CONFIG_TABLE = "prd_brandConfig"

DEFAULT_GXO_URL = "https://prdedi.gxo.com:4084/sync/mft/tlg_it/shipmentStatusUpdate"

DEFAULT_KIBO_HOST = "tp3.mozu.com"
DEFAULT_KIBO_AUTH_URL = "https://home.mozu.com/api/platform/applications/authtickets/oauth"

DEFAULT_UPDATE_REASON = "external"
# data.reasonMessage on the warehouse event. The warehouse has no use for a
# per-shipment explanation, so the console does not ask for one and every event
# carries this; a hand-written CSV can still override it with a reasonMessage
# column, and --reason-message changes it for a whole run.
DEFAULT_REASON_MESSAGE = "Cancelled"

# The Kibo step, for rows that ask for one. Kept in step with the defaults of
# scripts/process_cancellations.py, which cancels in Kibo and nowhere else.
DEFAULT_KIBO_REASON_CODE = "CustomerChangedTheirMind"
DEFAULT_KIBO_MORE_INFO = "Unspecified"

# A shipment Kibo already reports in one of these states is left alone: there
# is nothing left to cancel, and a PUT would only return an error. REASSIGNED
# is in here because the shipment that was reassigned is no longer the one
# doing the work.
TERMINAL_STATUSES = {
    "CANCELED", "CANCELLED", "CLOSED", "COMPLETE", "COMPLETED",
    "FULFILLED", "SHIPPED", "PICKEDUP", "PICKED_UP", "DELETED", "REASSIGNED",
}

# A shipmentOrderNumber is supposed to identify one shipment. Where more than
# one shipment still in play carries the same one, nothing in the input says
# which was meant, so the record is refused — at the warehouse and in Kibo
# both. What counts as "still in play" depends on the channel the shipment
# belongs to, items[].data.channel in the getShipments response.
FARFETCH_CHANNEL = "FARFETCH"
# Farfetch: anything that is not one of these is still in play.
FARFETCH_SETTLED_STATUSES = {"CANCELED", "CANCELLED", "FULFILLED", "REASSIGNED"}
# Everywhere else: only a shipment READY at a GX location is, since that is the
# only kind this worker cancels at the warehouse anyway.
OTHER_LIVE_STATUS = "READY"
GX_LOCATION_MARK = "GX"

DEFAULT_TENANT_ID = ""
DEFAULT_SITE_ID = ""

# Kept in step with BRAND_TENANTS in scripts/process_cancellations.py and in
# shared/console.py of the applications repository.
BRAND_TENANTS = {
    "DG": "29916", "LN": "29917", "MO": "29988", "SC": "29989",
    "CO": "29990", "RC": "29990", "WL": "29991", "SW": "29992",
    "CA": "29993", "CV": "30014", "HB": "30014", "BA": "30014",
    "RL": "30016", "OW": "30016", "FA": "30017", "VW": "30017",
    "DJ": "30018", "AT": "30019", "LA": "30019", "PL": "30020",
    "CL": "30020", "HE": "30021", "FE": "30022", "CR": "30022",
    "FO": "30023", "EF": "30023", "PJ": "30475", "FU": "32145",
    "WF": "32147", "ZH": "32147", "VE": "32147", "BO": "33692",
    "AL": "33693", "MA": "33693", "PA": "33693", "FL": "33693",
    "BB": "33694", "TM": "54516",
}

BQ_SCOPES = ["https://www.googleapis.com/auth/bigquery"]
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

# Every string on a shipment item a CSV productId could be referring to.
ITEM_ID_FIELDS = (
    "productCode", "upc", "sku", "variationProductCode", "partNumber",
    "originalOrderItemId", "productId", "itemId",
)

# Outcomes that count as the record having been dealt with.
SUCCESS_OUTCOMES = {"success"}
# Not a success and not a skip: the record was understood but refused, because
# more than one live shipment answers to its shipmentOrderNumber. It lands in
# the error folder so that a person decides which one to cancel.
AMBIGUOUS_OUTCOME = "ambiguous"
# Outcomes that are neither a success nor a failure: nothing needed doing.
# 'already_terminal' is a shipment Kibo had already closed, and
# 'not_sent' a Kibo step held back because the warehouse step failed — the
# failure is already reported on the warehouse row, and counting it twice
# would make one bad record look like two.
SKIP_OUTCOMES = {"has_other_products", "dry_run", "already_terminal", "not_sent",
                 "kibo_disabled"}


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
    """Trim a value to a string, without Excel's trailing '.0' on whole numbers."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value).strip()
    return text[:-2] if re.fullmatch(r"\d+\.0", text) else text


def normalize_header(value: Any) -> str:
    return re.sub(r"[\s_\-]+", "", str(value or "").strip().lower())


TRUE_WORDS = {"y", "yes", "true", "t", "1", "x", "si", "sì", "oui", "kibo", "both"}
FALSE_WORDS = {"n", "no", "false", "f", "0", "-", "none", "warehouse", "warehouseonly"}


def as_bool(value: Any, default: bool = False) -> bool:
    """
    Read a CSV yes/no cell.

    An empty cell — and anything unrecognisable — is the caller's `default`,
    which is how a row that says nothing follows the run's setting while a row
    that says 'no' keeps saying no.
    """
    text = re.sub(r"[\s_\-]+", "", clean(value).lower())
    if not text:
        return default
    if text in TRUE_WORDS:
        return True
    if text in FALSE_WORDS:
        return False
    return default


def is_terminal_status(status: str) -> bool:
    return clean(status).upper().replace(" ", "").replace("-", "_") in TERMINAL_STATUSES


def normalize_id(value: Any) -> str:
    """Identifier comparison: case-insensitive and blind to spaces and hyphens."""
    return re.sub(r"[\s_\-]+", "", clean(value)).upper()


def excerpt_of(response: Any, max_chars: int = 600) -> str:
    if response is None:
        return ""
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


def stamp_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")


def event_timestamp() -> str:
    """'2026-11-15T09:33:21.482Z', the format the GXO endpoint expects."""
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def brand_prefix(*values: str) -> str:
    """The two-letter brand code opening the first value that has one."""
    for value in values:
        text = clean(value).upper()
        if len(text) >= 2 and text[:2].isalpha():
            return text[:2]
    return ""


def load_tenant_map(extra: str = "") -> Dict[str, str]:
    """BRAND_TENANTS, with KIBO_TENANT_MAP and --tenant-map merged over it."""
    tenants = dict(BRAND_TENANTS)
    for source, raw in (("KIBO_TENANT_MAP", os.environ.get("KIBO_TENANT_MAP", "")),
                        ("--tenant-map", extra)):
        raw = clean(raw)
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            fail(f"{source} is not valid JSON: {exc}")
            return tenants
        if not isinstance(parsed, dict):
            fail(f'{source} must be a JSON object of {{"BRAND": "tenantId"}}.')
        for prefix, tenant in parsed.items():
            tenants[clean(prefix).upper()] = clean(tenant)
    return tenants


def derive_external_order_id(shipment_order_number: str) -> str:
    """
    'OW-USA00037769' -> 'OW-US-00037769'.

    The shipmentOrderNumber carries a site letter in 6th position where the
    externalOrderId carries a hyphen. Returns '' when the number is too short.
    """
    value = clean(shipment_order_number)
    if len(value) < 7:
        return ""
    return value[:5] + "-" + value[6:]


# ---------------------------------------------------------------------------
# Credentials
# ---------------------------------------------------------------------------

def load_json_env(name: str) -> Dict[str, Any]:
    raw = os.environ.get(name, "").strip().lstrip("\ufeff")
    if not raw:
        fail(f"Environment variable {name} is empty. Check the repository secret.")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        fail(f"Environment variable {name} does not contain valid JSON: {exc}")
    if not isinstance(data, dict):
        fail(f"Environment variable {name} must contain a JSON object.")
    return data


def gxo_api_key() -> str:
    """
    The endpoint key. GXO_API_KEY may hold the raw key or the whole
    GXO_endpoint_key.json, which carries it under 'api_key'.
    """
    raw = os.environ.get("GXO_API_KEY", "").strip().lstrip("\ufeff")
    if not raw:
        fail("Environment variable GXO_API_KEY is empty. Check the repository secret.")
    if raw.startswith("{"):
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            fail(f"GXO_API_KEY looks like JSON but does not parse: {exc}")
            return ""
        key = clean(data.get("api_key") or data.get("apiKey") or data.get("key"))
        if not key:
            fail("GXO_API_KEY is a JSON object with no 'api_key' field.")
        return key
    return raw


def kibo_credentials() -> Dict[str, str]:
    data = load_json_env("KIBO_API_CREDS")
    client_id = clean(data.get("client_id"))
    client_secret = clean(data.get("client_secret"))
    if not client_id or not client_secret:
        fail("KIBO_API_CREDS must carry a non-empty client_id and client_secret.")
    return {"client_id": client_id, "client_secret": client_secret}


# ---------------------------------------------------------------------------
# Item matching
# ---------------------------------------------------------------------------

def item_identifiers(item: Dict[str, Any]) -> List[str]:
    """Every string on a shipment item that a CSV productId could refer to."""
    values: List[str] = []
    for key in ITEM_ID_FIELDS:
        text = clean(item.get(key))
        if text:
            values.append(text)
    options = item.get("options")
    if isinstance(options, list):
        for option in options:
            if not isinstance(option, dict):
                continue
            for key in ("stringValue", "value"):
                text = clean(option.get(key))
                if text:
                    values.append(text)
    data = item.get("data")
    if isinstance(data, dict):
        for key in ("productCode", "sku", "upc"):
            text = clean(data.get(key))
            if text:
                values.append(text)
    return values


def item_matches_product(item: Dict[str, Any], product_id: str) -> bool:
    wanted = normalize_id(product_id)
    if not wanted:
        return False
    return any(normalize_id(value) == wanted for value in item_identifiers(item))


def item_label(item: Dict[str, Any]) -> str:
    """A short name for an item, for the 'other products' message."""
    for key in ("productCode", "sku", "upc", "variationProductCode", "partNumber"):
        text = clean(item.get(key))
        if text:
            return text
    name = clean(item.get("name"))
    return name or "(unnamed item)"


def shipments_in_payload(payload: Any) -> List[Dict[str, Any]]:
    """Accept a shipment, a list of shipments, or a getShipments HAL response."""
    if isinstance(payload, list):
        return [entry for entry in payload if isinstance(entry, dict)]
    if not isinstance(payload, dict):
        return []
    embedded = payload.get("_embedded")
    if isinstance(embedded, dict):
        shipments = embedded.get("shipments")
        if isinstance(shipments, list):
            return [entry for entry in shipments if isinstance(entry, dict)]
    if isinstance(payload.get("items"), list) or payload.get("shipmentNumber") is not None:
        return [payload]
    return []


def shipment_order_number_of(shipment: Dict[str, Any]) -> str:
    data = shipment.get("data")
    if isinstance(data, dict):
        value = clean(data.get("shipmentOrderNumber"))
        if value:
            return value
    return clean(shipment.get("shipmentOrderNumber"))


def shipment_number_of(shipment: Dict[str, Any]) -> str:
    """The Kibo shipment number, which is what the cancellation is addressed to."""
    for key in ("shipmentNumber", "shipmentId", "number"):
        value = clean(shipment.get(key))
        if value:
            return value
    return ""


def shipment_status_of(shipment: Dict[str, Any]) -> str:
    for key in ("shipmentStatus", "status"):
        value = clean(shipment.get(key))
        if value:
            return value
    workflow = shipment.get("workflowState")
    if isinstance(workflow, dict):
        return clean(workflow.get("shipmentState"))
    return ""


def channel_of(shipment: Dict[str, Any]) -> str:
    """
    The sales channel a shipment belongs to, from items[].data.channel.

    The items of one shipment belong to one channel, so the first item that
    names one answers for the shipment; a shipment-level field is read as a
    fallback for responses shaped differently.
    """
    for item in shipment_items(shipment):
        data = item.get("data")
        if isinstance(data, dict):
            value = clean(data.get("channel"))
            if value:
                return value
        value = clean(item.get("channel"))
        if value:
            return value
    data = shipment.get("data")
    if isinstance(data, dict):
        value = clean(data.get("channel"))
        if value:
            return value
    return clean(shipment.get("channel"))


def location_of(shipment: Dict[str, Any]) -> str:
    """The location a shipment is assigned to, whichever field names it."""
    for key in ("locationName", "locationCode", "fulfillmentLocationName",
                "fulfillmentLocationCode", "locationId"):
        value = clean(shipment.get(key))
        if value:
            return value
    return ""


def is_in_play(shipment: Dict[str, Any]) -> bool:
    """
    Whether a shipment still counts when deciding if a shipmentOrderNumber is
    ambiguous. Two of these under one number and nothing is cancelled.

    Farfetch       anything not already canceled, fulfilled or reassigned.
    anything else  READY, at a GX location — the only kind this worker cancels
                   at the warehouse.
    """
    status = clean(shipment_status_of(shipment)).upper().replace(" ", "").replace("-", "_")
    if clean(channel_of(shipment)).upper() == FARFETCH_CHANNEL:
        return status not in FARFETCH_SETTLED_STATUSES
    return status == OTHER_LIVE_STATUS and GX_LOCATION_MARK in location_of(shipment).upper()


def describe_shipment(shipment: Dict[str, Any]) -> str:
    """One shipment, named the way the log names it."""
    return (f"{shipment_number_of(shipment) or '?'}"
            f"[{shipment_status_of(shipment) or '?'}"
            f"@{location_of(shipment) or '?'}"
            f", {channel_of(shipment) or 'no channel'}]")


def select_shipments(
    shipments: List[Dict[str, Any]], shipment_order_number: str
) -> Tuple[List[Dict[str, Any]], str]:
    """
    The shipments of a getShipments response that belong to this
    shipmentOrderNumber, or (<empty>, why not).

    When no shipment in the response carries the field at all, the response is
    the order's shipments and all of them are kept rather than guessing.
    """
    matching = [
        shipment for shipment in shipments
        if normalize_id(shipment_order_number_of(shipment))
        == normalize_id(shipment_order_number)
    ]
    if matching:
        return matching, ""
    if any(shipment_order_number_of(shipment) for shipment in shipments):
        return [], (
            f"{len(shipments)} shipment(s) came back, none with shipmentOrderNumber "
            f"{shipment_order_number}"
        )
    return shipments, ""


def shipment_items(shipment: Dict[str, Any]) -> List[Dict[str, Any]]:
    items = shipment.get("items")
    if not isinstance(items, list):
        return []
    return [item for item in items if isinstance(item, dict)]



# ---------------------------------------------------------------------------
# Kibo client
#
# It reads for the product gate, and it cancels a whole shipment for rows that
# ask for the Kibo step — never before the warehouse event has been accepted.
# ---------------------------------------------------------------------------

class KiboClient:
    def __init__(self, credentials: Dict[str, str], auth_url: str, host: str,
                 timeout: float, max_retries: int) -> None:
        self.credentials = credentials
        self.auth_url = auth_url
        self.host = host
        self.timeout = timeout
        self.max_retries = max_retries
        self.session = requests.Session()
        self._tokens: Dict[str, Tuple[str, float]] = {}
        # One record is read once: the duplicate check, the product gate and
        # the cancellation all want the same getShipments response. Cleared
        # between records, because the run itself changes shipments.
        self._shipments: Dict[Tuple[str, str, str], Tuple[List[Dict[str, Any]], str]] = {}

    def forget_shipments(self) -> None:
        self._shipments.clear()

    def token_for_tenant(self, tenant_id: str, force_refresh: bool = False) -> str:
        tenant_id = clean(tenant_id)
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
            fail(
                f"Kibo authentication failed for tenant {tenant_id} "
                f"(HTTP {response.status_code}): {excerpt_of(response)}"
            )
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

    def headers(self, tenant_id: str, site_id: str,
                correlation_id: str = "") -> Dict[str, str]:
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self.token_for_tenant(tenant_id)}",
            "x-vol-tenant": clean(tenant_id),
        }
        if clean(site_id):
            headers["x-vol-site"] = clean(site_id)
        if correlation_id:
            headers["x-vol-correlation"] = correlation_id
        return headers

    def request(self, method: str, url: str, tenant_id: str, site_id: str,
                json_body: Optional[Dict[str, Any]] = None,
                correlation_id: str = "") -> Tuple[Optional[Any], str]:
        last_error = ""
        last_response = None
        for attempt in range(1, self.max_retries + 1):
            try:
                response = self.session.request(
                    method,
                    url,
                    headers=self.headers(tenant_id, site_id, correlation_id),
                    json=json_body,
                    timeout=self.timeout,
                )
                last_response = response
            except requests.RequestException as exc:
                last_error = str(exc)
                if attempt < self.max_retries:
                    time.sleep(retry_sleep_seconds(attempt))
                    continue
                return None, last_error

            if response.status_code == 401 and attempt < self.max_retries:
                self.token_for_tenant(tenant_id, force_refresh=True)
                time.sleep(retry_sleep_seconds(attempt, response))
                continue
            if response.status_code in RETRYABLE_STATUS_CODES and attempt < self.max_retries:
                time.sleep(retry_sleep_seconds(attempt, response))
                continue
            return response, ""
        return last_response, last_error or "Unknown error"

    @staticmethod
    def order_id_variants(*values: str) -> List[str]:
        """
        The forms of an order number worth trying as Kibo's externalOrderId.

        The two systems spell the same order differently in exactly one place:
        the sixth character. The warehouse and prd_orders carry a generation
        letter there — `LN-CTA1929379009-4` — while Kibo's externalOrderId has
        a hyphen — `LN-CT-1929379009-4`. Everything else matches, so a lookup
        by the first form finds nothing and the shipment looks absent when it
        is sitting there in READY.

        Given one or more numbers, this returns each as it stands plus, where
        the sixth character is a letter, the same number with a hyphen in its
        place. Order is preserved and duplicates dropped, so the caller tries
        the most likely spelling first.
        """
        found: List[str] = []
        for value in values:
            text = clean(value)
            if not text:
                continue
            # derive_external_order_id is the same rule the queueing worker
            # already applies; this only makes the reconciler use it too.
            for candidate in (text, derive_external_order_id(text)):
                if candidate and candidate not in found:
                    found.append(candidate)
        return found

    def get_shipments_for_order(
        self, tenant_id: str, site_id: str, *numbers: str
    ) -> Tuple[List[Dict[str, Any]], str, str]:
        """
        The order's shipments, trying each spelling of its number in turn.

        Returns (shipments, the spelling that found them, error). The first
        candidate that comes back with anything wins; an empty result is not an
        error, so the next spelling is tried. An actual failure — a refused
        call, a bad response — stops it there and is returned.
        """
        candidates = self.order_id_variants(*numbers)
        if not candidates:
            return [], "", "no order number to query Kibo by"

        last_error = ""
        for candidate in candidates:
            shipments, error = self.get_shipments_by_external_order_id(
                tenant_id, site_id, candidate
            )
            if error:
                last_error = error
                continue
            if shipments:
                return shipments, candidate, ""
        return [], candidates[-1], last_error

    def get_shipments_by_external_order_id(
        self, tenant_id: str, site_id: str, external_order_id: str
    ) -> Tuple[List[Dict[str, Any]], str]:
        """
        GET /api/commerce/shipments?filter=externalOrderId=={value}

        Tenant-wide: the search deliberately sends no x-vol-site. That header
        scopes the result to one site, and a brand can have several — LN's
        orders sit on 49804 as well as the 49801 in BRAND_KIBO_SITES — so a
        site-scoped search hides every shipment on any other one and the
        shipment looks absent when it is sitting there in READY.

        site_id is still accepted, and ignored, so every caller reads the same
        and none of them can reintroduce the scoping by passing one. The writes
        still need a site, and they take the shipment's own.
        """
        key = (clean(tenant_id), clean(external_order_id))
        if key in self._shipments:
            return self._shipments[key]
        shipments, error = self._fetch_shipments(*key)
        self._shipments[key] = (shipments, error)
        return shipments, error

    def _fetch_shipments(
        self, tenant_id: str, external_order_id: str
    ) -> Tuple[List[Dict[str, Any]], str]:
        filter_value = quote(f"externalOrderId=={clean(external_order_id)}", safe="=")
        url = (
            f"https://t{clean(tenant_id)}.{self.host}"
            f"/api/commerce/shipments?filter={filter_value}&pageSize=200"
        )
        # No site: see get_shipments_by_external_order_id.
        response, error = self.request("GET", url, tenant_id, "")
        if response is None:
            return [], error
        if not (200 <= response.status_code < 300):
            return [], f"HTTP {response.status_code}: {excerpt_of(response, 300)}"
        try:
            payload = response.json()
        except ValueError:
            return [], "The getShipments response was not JSON."
        return shipments_in_payload(payload), ""

    def cancel_shipment(
        self, tenant_id: str, site_id: str, shipment_number: str,
        reason_code: str, more_info: str, send_notifications: bool,
        correlation_id: str = "",
    ) -> Tuple[bool, str, str]:
        """
        PUT /api/commerce/shipments/{shipmentNumber}/canceled

        The whole shipment, which is the only thing this worker cancels in
        Kibo: the warehouse event it follows has no item granularity either.
        """
        url = (
            f"https://t{clean(tenant_id)}.{self.host}"
            f"/api/commerce/shipments/{quote(clean(shipment_number), safe='')}/canceled"
        )
        body = {
            "blockAssignment": False,
            "canceledReason": {"reasonCode": reason_code, "moreInfo": more_info},
            "sendNotifications": send_notifications,
        }
        response, error = self.request(
            "PUT", url, tenant_id, site_id, json_body=body, correlation_id=correlation_id
        )
        if response is None:
            return False, error, ""
        ok = 200 <= response.status_code < 300
        return ok, "" if ok else f"HTTP {response.status_code}", excerpt_of(response)




# ---------------------------------------------------------------------------
# BigQuery row — tlg-wlfs-prd til.prd_orders
# ---------------------------------------------------------------------------

@dataclass
class OrderRow:
    shipment_order_number: str = ""
    logistic_order_number: str = ""
    location_name: str = ""
    brand: str = ""
    brand_code: str = ""


# ---------------------------------------------------------------------------
# GXO client
# ---------------------------------------------------------------------------

class LegacyTLSAdapter(HTTPAdapter):
    """
    The GXO endpoint negotiates legacy (unsafe) renegotiation, which OpenSSL 3
    refuses by default. OP_LEGACY_SERVER_CONNECT (0x4) allows it. The host also
    presents a certificate chain this runner cannot verify, so verification is
    off — the same compromise the original desktop script makes.
    """

    def init_poolmanager(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        context = create_urllib3_context()
        context.options |= 0x4
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        kwargs["ssl_context"] = context
        return super().init_poolmanager(*args, **kwargs)


class GxoClient:
    def __init__(self, url: str, api_key: str, timeout: float, max_retries: int,
                 update_reason: str) -> None:
        self.url = url
        self.api_key = api_key
        self.timeout = timeout
        self.max_retries = max_retries
        self.update_reason = update_reason
        self.session = requests.Session()
        self.session.mount("https://", LegacyTLSAdapter())
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    def build_payload(self, order: OrderRow, reason_message: str) -> Dict[str, Any]:
        return {
            "eventType": "CANCEL",
            "eventClass": "SHIPMENT",
            "eventId": str(uuid.uuid4()).upper(),
            "eventTimestamp": event_timestamp(),
            "data": {
                "shipmentOrderNumber": order.shipment_order_number,
                "logisticOrderNumber": order.logistic_order_number,
                # The warehouse calls this a locationCode; prd_orders calls it a
                # locationName. Same value, as in the original script.
                "locationCode": order.location_name,
                "brandCode": order.brand_code,
                "brand": order.brand,
                # Always empty: the warehouse reads an empty products array as
                # "the whole shipment", and that is the only thing it can act on.
                "products": [],
                "updateReason": self.update_reason,
                "reasonMessage": reason_message,
            },
        }

    def send(self, payload: Dict[str, Any]) -> Tuple[Optional[int], str, str]:
        """Return (status_code, error, response_excerpt)."""
        headers = {"Content-Type": "application/json", "api_key": self.api_key}
        last_error = ""
        for attempt in range(1, self.max_retries + 1):
            try:
                response = self.session.post(
                    self.url, headers=headers, json=payload,
                    timeout=self.timeout, verify=False,
                )
            except requests.RequestException as exc:
                last_error = str(exc)
                if attempt < self.max_retries:
                    time.sleep(retry_sleep_seconds(attempt))
                    continue
                return None, last_error, ""

            if response.status_code in RETRYABLE_STATUS_CODES and attempt < self.max_retries:
                time.sleep(retry_sleep_seconds(attempt, response))
                continue
            ok = 200 <= response.status_code < 300
            return (
                response.status_code,
                "" if ok else f"HTTP {response.status_code}",
                excerpt_of(response),
            )
        return None, last_error or "Unknown error", ""


