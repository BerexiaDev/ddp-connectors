"""Read-only HubSpot CRM source, exposed through the table methods used by DDP."""
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import re
import time

from loguru import logger
import requests
from requests.auth import AuthBase

from ..diagnostics import record_ping_failure
from ..retry import RetryPolicy


API_VERSION = "2026-09"
PAGE_SIZE = 100  # Maximum accepted by both the list and the batch read endpoints.
MAX_BATCH_ROWS = 1_000  # Records carry hundreds of columns; keep batches small in memory.
MAX_RETRY_AFTER_SECONDS = 30
RETRYABLE_STATUSES = {423, 429, 477, 500, 502, 503, 504, 521, 523, 524}
POSTGRES_IDENTIFIER_BYTES = 63

# Table name -> scope that a token needs to read it.
TABLES = {
    "contacts": "crm.objects.contacts.read",
    "companies": "crm.objects.companies.read",
    "deals": "crm.objects.deals.read",
    "tickets": "tickets",
}
RECORD_ID = "hs_object_id"

# HubSpot property type -> (data mart type, UI type). Unknown types are kept as text.
TYPE_MAP = {
    "string": ("TEXT", "string"),
    "enumeration": ("TEXT", "string"),
    "number": ("NUMERIC", "number"),
    "bool": ("BOOLEAN", "boolean"),
    "date": ("DATE", "Date"),
    "datetime": ("TIMESTAMP", "Datetime"),  # Stored in UTC.
}
INTERNAL_TYPES = {"object_coordinates", "json"}  # HubSpot internal use only.
EPOCH = datetime(1970, 1, 1)


class HubspotError(Exception):
    """HubSpot rejected a request. Never carries the token, headers or records."""

    def __init__(self, status, message, *, policy=None, retry_after=0):
        super().__init__(f"HubSpot API error {status}: {message}")
        self.status = status
        self.policy = policy
        self.retry_after = retry_after


class _BearerAuth(AuthBase):
    # An explicit auth object also stops requests from using a .netrc entry instead.
    def __init__(self, token):
        self._token = token

    def __call__(self, request):
        request.headers["Authorization"] = f"Bearer {self._token}"
        return request


class HubspotConnector(RetryPolicy):
    """HubSpot objects are tables and their properties are columns."""

    max_connection_retries = 5
    base_url = "https://api.hubapi.com"
    request_timeout = (10, 60)
    full_sync_only = True  # No SQL cursor, incremental/log replay or partition bounds.

    def __init__(self, secret):
        self.secret = (secret or "").strip()
        if not self.secret:
            raise ValueError("A HubSpot access token is required")
        self.driver = "hubspot"
        self.last_error = None
        self.last_error_details = None
        # DDL, INSERT columns and streamed rows must agree within one sync run.
        self._columns_cache = {}

    # ------------------------------------------------------------------ HTTP

    def get_connection(self):
        session = requests.Session()
        session.auth = _BearerAuth(self.secret)
        session.headers["Accept"] = "application/json"
        return session

    def _is_retryable_connection_error(self, error, *, connecting=False):
        if isinstance(error, HubspotError):
            # The daily quota only resets at midnight, so waiting seconds cannot help.
            return error.status in RETRYABLE_STATUSES and error.policy != "DAILY"
        if isinstance(error, requests.exceptions.SSLError):
            return False
        return isinstance(error, (requests.exceptions.ConnectionError, requests.exceptions.Timeout,
                                  requests.exceptions.ChunkedEncodingError))

    def _request(self, session, method, path, **kwargs):
        """Send one read. Each page has its own retry budget, so a long sync survives
        a brief outage. POST is only used for the read-only batch and search endpoints."""
        def _send():
            with session.request(method, self.base_url + path, timeout=self.request_timeout,
                                 allow_redirects=False, **kwargs) as response:
                if response.status_code not in (200, 207):
                    error = self._response_error(response)
                    self._retry_after = error.retry_after
                    raise error
                return response.json()

        self._retry_after = 0
        return self._run_with_retry(f"{method} {path}", _send)

    def _wait_for_retry(self, operation_name, retry_number):
        super()._wait_for_retry(operation_name, retry_number)
        remaining = self._retry_after - retry_number * self.retry_backoff_seconds
        self._retry_after = 0
        if remaining > 0:
            time.sleep(remaining)

    @staticmethod
    def _response_error(response):
        try:
            body = response.json()
        except ValueError:
            body = None
        body = body if isinstance(body, dict) else {}
        try:
            # Documented in seconds for some errors and milliseconds for others: cap it.
            retry_after = min(max(float(response.headers.get("Retry-After", 0)), 0), MAX_RETRY_AFTER_SECONDS)
        except ValueError:
            retry_after = 0
        return HubspotError(response.status_code, body.get("message") or response.reason or "no details",
                            policy=body.get("policyName"), retry_after=retry_after)

    def describe_error(self, error):
        if isinstance(error, HubspotError):
            if error.status == 401:
                return "HubSpot rejected the access token. Check that it is correct and still active."
            if error.status == 403:
                return ("The HubSpot access token cannot read any supported object. "
                        f"Grant at least one of these scopes: {', '.join(TABLES.values())}.")
        if isinstance(error, (requests.exceptions.ConnectionError, requests.exceptions.Timeout)):
            return "Could not reach the HubSpot API. Check the outbound network access."
        return str(error)

    def ping(self) -> bool:
        """The token is usable when it can read at least one supported object."""
        self.last_error = None
        self.last_error_details = None
        try:
            with self.get_connection() as session:
                denied = None
                for table_name in TABLES:
                    try:
                        self._request(session, "GET", self._objects_path(table_name), params={"limit": 1})
                        return True
                    except HubspotError as error:
                        if error.status != 403:
                            raise
                        denied = error
                raise denied
        except Exception as error:
            record_ping_failure(self, error)
            return False

    # -------------------------------------------------------------- metadata

    @staticmethod
    def _objects_path(table_name):
        if table_name not in TABLES:
            raise ValueError(f"Unsupported HubSpot object '{table_name}'. Supported objects: {', '.join(TABLES)}")
        return f"/crm/objects/{API_VERSION}/{table_name}"

    def get_default_schema(self):
        return None  # HubSpot has no schemas.

    def get_connection_tables(self):
        return list(TABLES)

    def get_table_indexes(self, table_name):
        return []

    def _columns(self, table_name):
        """Record id first, then every active property sorted by name."""
        if table_name in self._columns_cache:
            return self._columns_cache[table_name]
        self._objects_path(table_name)  # Reject unsupported names before using them in a URL.
        with self.get_connection() as session:
            try:
                body = self._request(session, "GET", f"/crm/properties/{API_VERSION}/{table_name}")
            except HubspotError as error:
                if error.status == 403:
                    raise PermissionError(f"The HubSpot access token cannot read '{table_name}'. "
                                          f"Grant the scope '{TABLES[table_name]}'.") from error
                raise
        columns = [{"property": RECORD_ID, "name": RECORD_ID, "kind": "id"}]
        for item in sorted(body["results"], key=lambda item: item["name"]):
            if item["name"] == RECORD_ID or item.get("archived") or item.get("type") in INTERNAL_TYPES:
                continue
            columns.append({"property": item["name"], "name": self._column_name(item["name"]),
                            "kind": item.get("type")})
        self._columns_cache[table_name] = columns
        return columns

    @staticmethod
    def _column_name(name):
        """PostgreSQL silently truncates long names, which could merge two properties."""
        encoded = name.encode()
        if len(encoded) <= POSTGRES_IDENTIFIER_BYTES:
            return name
        digest = hashlib.sha256(encoded).hexdigest()[:8]
        return f"{encoded[:POSTGRES_IDENTIFIER_BYTES - 9].decode(errors='ignore')}_{digest}"

    @staticmethod
    def _types(kind):
        return ("BIGINT", "number") if kind == "id" else TYPE_MAP.get(kind, ("TEXT", "string"))

    def get_connection_columns(self, table_name):
        return [{"name": column["name"], "alias": column["name"], "type": self._types(column["kind"])[1]}
                for column in self._columns(table_name)]

    def extract_table_schema(self, table_name):
        return [{
            "position": position,
            "name": column["name"],
            "type": self._types(column["kind"])[0],
            "length": None,
            "nullable": "NO" if column["kind"] == "id" else "YES",
            "default": None,
            "primary_key": "YES" if column["kind"] == "id" else "NO",
            "foreign_key": "NO",
            "is_index": "NO",
        } for position, column in enumerate(self._columns(table_name))]

    def count_table_rows(self, table_name):
        """Search reports the full total, although it only pages through 10,000 results.
        Its index can lag behind the records, so use this for progress only."""
        body = {"filterGroups": [], "sorts": [], "properties": [RECORD_ID], "limit": 1}
        with self.get_connection() as session:
            return int(self._request(session, "POST", self._objects_path(table_name) + "/search", json=body)["total"])

    # ------------------------------------------------------------------ rows

    def stream_batch(self, table_name, batch_size=MAX_BATCH_ROWS):
        """Yield batches of row tuples, in the column order of extract_table_schema()."""
        columns = self._columns(table_name)
        batch_size = max(1, min(batch_size, MAX_BATCH_ROWS))
        invalid = Counter()
        rows = []
        with self.get_connection() as session:
            for records in self._pages(session, table_name, [column["property"] for column in columns]):
                rows.extend(self._row(record, columns, invalid) for record in records)
                while len(rows) >= batch_size:
                    yield rows[:batch_size]
                    rows = rows[batch_size:]
        if rows:
            yield rows
        if invalid:
            logger.warning(f"HubSpot {table_name}: values that do not match their property type "
                           f"were stored as NULL: {dict(invalid)}")

    def _pages(self, session, table_name, properties):
        """List record ids, then read their properties in a POST body: naming hundreds
        of properties in the list URL would exceed HubSpot's URL length limit."""
        path = self._objects_path(table_name)
        after = None
        while True:
            params = {"limit": PAGE_SIZE, "properties": RECORD_ID}
            if after is not None:
                params["after"] = after
            page = self._request(session, "GET", path, params=params)
            ids = [record["id"] for record in page["results"]]
            if ids:
                body = self._request(session, "POST", path + "/batch/read", json={
                    "properties": properties, "inputs": [{"id": record_id} for record_id in ids]})
                # A record deleted between both calls is reported as missing, not as a failure.
                for error in body.get("errors") or []:
                    if error.get("category") != "OBJECT_NOT_FOUND":
                        raise HubspotError(207, error.get("message") or "batch read failed")
                # An id merged between both calls returns the surviving record, which is
                # listed under its own id: keep each requested record once.
                found = {record["id"]: record for record in body["results"]}
                yield [found[record_id] for record_id in ids if record_id in found]
            following = ((page.get("paging") or {}).get("next") or {}).get("after")
            if following is None:
                return
            if following == after:
                raise RuntimeError(f"HubSpot returned the same page twice for '{table_name}'")
            after = following

    @classmethod
    def _row(cls, record, columns, invalid):
        values = record.get("properties") or {}
        row = []
        for column in columns:
            if column["kind"] == "id":
                row.append(int(record["id"]))
                continue
            try:
                row.append(cls._convert(values.get(column["property"]), column["kind"]))
            except (ValueError, OverflowError, InvalidOperation):
                invalid[column["name"]] += 1
                row.append(None)
        return tuple(row)

    @staticmethod
    def _convert(value, kind):
        """HubSpot sends every value as a string, and an empty string for no value."""
        if value is None or value == "":
            return None
        value = str(value)
        if kind == "number":
            number = Decimal(value)
            if not number.is_finite():
                raise ValueError("Not a finite number")
            return number
        if kind == "bool":
            if value.lower() not in ("true", "false"):
                raise ValueError("Not a boolean")
            return value.lower() == "true"
        if kind in ("date", "datetime"):
            if re.fullmatch(r"-?\d+", value):
                moment = EPOCH + timedelta(milliseconds=int(value))
            elif len(value) == 10:
                moment = datetime.combine(date.fromisoformat(value), datetime.min.time())
            else:
                # Python 3.10 only parses 3 or 6 fractional digits and no "Z" suffix.
                text = re.sub(r"\.(\d+)", lambda match: "." + match[1][:6].ljust(6, "0"), value)
                moment = datetime.fromisoformat(re.sub(r"[zZ]$", "+00:00", text))
                if moment.tzinfo:
                    moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
            return moment.date() if kind == "date" else moment
        return value.replace("\x00", "")  # PostgreSQL text cannot hold NUL.
