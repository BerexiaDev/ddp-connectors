"""HubSpot source contracts against a local HTTP server that imitates the CRM API."""
from datetime import date, datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

from ddp_connectors.api_connectors import hubspot_connector as hubspot
from ddp_connectors.connectors_factory import ConnectorFactory
from ddp_connectors.database_connectors.postgres_connector import PostgresConnector

TOKEN = "pat-test-token-value"
LONG_NAME = "a_property_name_that_is_much_longer_than_postgresql_accepts_for_one_column"


def prop(name, type="string", **extra):
    return {"name": name, "type": type, "label": name.title(), **extra}


class FakeHubspot:
    """In-memory portal. `failures` holds responses to send before the real ones."""

    def __init__(self):
        self.properties = [prop("hs_object_id", "number"), prop("email"), prop("amount", "number"),
                           prop("active", "bool"), prop("birth", "date"), prop("createdate", "datetime"),
                           prop("stage", "enumeration"), prop(LONG_NAME), prop("old", archived=True),
                           prop("internal", "json")]
        self.records = {}
        self.deleted = set()  # Listed, but gone when their properties are read.
        self.merged = {}  # Listed id -> surviving id returned when its properties are read.
        self.denied = set()
        self.failures = []
        self.requests = []
        portal = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _handle(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                status, payload, headers = portal.respond(self.command, self.path, body, self.headers)
                data = json.dumps(payload).encode()
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = _handle

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def respond(self, method, target, body, headers):
        url = urlparse(target)
        query = {key: value[0] for key, value in parse_qs(url.query).items()}
        self.requests.append((method, url.path, query, body))
        if headers.get("Authorization") != f"Bearer {TOKEN}":
            return 401, {"message": "Authentication credentials not found"}, {}
        if self.failures:
            status, payload, extra = self.failures.pop(0)
            return status, payload, extra
        parts = url.path.strip("/").split("/")
        table = parts[3]
        if table in self.denied:
            return 403, {"message": "This app hasn't been granted all required scopes"}, {}
        if parts[1] == "properties":
            return 200, {"results": self.properties}, {}
        ids = sorted(self.records, key=int)
        if parts[-1] == "search":
            return 200, {"total": len(ids), "results": []}, {}
        if parts[-2:] == ["batch", "read"]:
            assert len(body["inputs"]) <= 100
            found = [self.merged.get(item["id"], item["id"]) for item in body["inputs"]
                     if item["id"] not in self.deleted]
            missing = len(body["inputs"]) - len(found)
            payload = {"status": "COMPLETE", "results": [
                {"id": key, "properties": {name: self.records[key].get(name) for name in body["properties"]}}
                for key in found]}
            if missing:
                payload.update(numErrors=1, errors=[{"category": "OBJECT_NOT_FOUND", "message": "not found"}])
            return (207 if missing else 200), payload, {}
        limit = int(query["limit"])
        remaining = [key for key in ids if int(key) >= int(query.get("after", 0))]
        payload = {"results": [{"id": key, "properties": {}} for key in remaining[:limit]]}
        if len(remaining) > limit:
            payload["paging"] = {"next": {"after": remaining[limit]}}
        return 200, payload, {}


class HubspotConnectorTests(unittest.TestCase):
    def setUp(self):
        self.portal = FakeHubspot()
        self.addCleanup(self.portal.close)
        self.connector = self.connect()

    def connect(self, token=TOKEN):
        connector = ConnectorFactory().create_connector("hubspot", {
            "secret": token, "retry_backoff_seconds": 0, "database": "hubspot", "host": None})
        connector.base_url = self.portal.url
        return connector

    def rows(self, connector=None, **kwargs):
        connector = connector or self.connector
        names = [column["name"] for column in connector.extract_table_schema("contacts")]
        return [dict(zip(names, row)) for batch in connector.stream_batch("contacts", **kwargs) for row in batch]

    def test_factory_requires_a_token_and_trims_it(self):
        self.assertEqual(self.connect(f" {TOKEN}\n").secret, TOKEN)
        for token in (None, "", "  "):
            with self.subTest(token=token), self.assertRaisesRegex(ValueError, "access token"):
                ConnectorFactory().create_connector("hubspot", {"secret": token})

    def test_ping_accepts_a_token_limited_to_one_object(self):
        self.portal.denied = {"contacts", "companies", "deals"}
        self.assertTrue(self.connector.ping())
        self.assertIsNone(self.connector.last_error)

    def test_ping_explains_missing_scopes_bad_token_and_network(self):
        self.portal.denied = set(hubspot.TABLES)
        self.assertFalse(self.connector.ping())
        self.assertIn("crm.objects.contacts.read", self.connector.last_error)
        rejected = self.connect("pat-wrong-token")
        self.assertFalse(rejected.ping())
        self.assertIn("rejected the access token", rejected.last_error)
        self.connector.base_url = "http://127.0.0.1:9"
        self.assertFalse(self.connector.ping())
        self.assertIn("Could not reach", self.connector.last_error)

    def test_token_is_redacted_from_diagnostics(self):
        self.portal.failures = [(400, {"message": f"bad token {TOKEN}"}, {})]
        self.assertFalse(self.connector.ping())
        self.assertNotIn(TOKEN, self.connector.last_error)
        self.assertNotIn(TOKEN, json.dumps(self.connector.last_error_details))

    def test_tables_and_columns(self):
        self.assertEqual(self.connector.get_connection_tables(), ["contacts", "companies", "deals", "tickets"])
        self.assertIsNone(self.connector.get_default_schema())
        columns = {item["name"]: item["type"] for item in self.connector.get_connection_columns("contacts")}
        self.assertEqual({key: columns[key] for key in ("hs_object_id", "email", "amount", "active", "birth",
                                                        "createdate", "stage")},
                         {"hs_object_id": "number", "email": "string", "amount": "number", "active": "boolean",
                          "birth": "Date", "createdate": "Datetime", "stage": "string"})
        self.assertNotIn("old", columns)
        self.assertNotIn("internal", columns)

    def test_schema_starts_with_the_primary_key_and_fits_postgres_names(self):
        schema = self.connector.extract_table_schema("contacts")
        self.assertEqual((schema[0]["name"], schema[0]["type"], schema[0]["primary_key"], schema[0]["nullable"]),
                         ("hs_object_id", "BIGINT", "YES", "NO"))
        self.assertEqual([item["primary_key"] for item in schema].count("YES"), 1)
        names = [item["name"] for item in schema]
        self.assertEqual(len(names), len(set(names)))
        self.assertTrue(all(len(name.encode()) <= 63 for name in names))
        self.assertNotEqual(self.connector._column_name(LONG_NAME + "_1"), self.connector._column_name(LONG_NAME + "_2"))
        create, _ = PostgresConnector("h", "u", "p", 1, "d", "public").build_create_table_statement(
            "contacts", "hubspot", schema)
        self.assertIn('"hs_object_id" BIGINT NOT NULL', create)
        self.assertIn('PRIMARY KEY ("hs_object_id")', create)

    def test_values_are_converted_and_invalid_ones_become_null(self):
        self.portal.records = {
            "1": {"email": "a@example.test", "amount": "10.25", "active": "true", "birth": "1990-02-03",
                  "createdate": "2020-02-29T03:30:17.5Z", "stage": "a;b", LONG_NAME: "kept"},
            "2": {"email": "", "amount": "NaN", "active": "maybe", "birth": "631152000000",
                  "createdate": "1582947017123", "stage": None},
            "3": {"amount": "ten", "birth": "1990-99-99", "createdate": "2020-02-29T05:30:17+02:00"},
        }
        first, second, third = self.rows()
        self.assertEqual((first["hs_object_id"], first["amount"], first["active"], first["birth"], first["createdate"]),
                         (1, Decimal("10.25"), True, date(1990, 2, 3), datetime(2020, 2, 29, 3, 30, 17, 500000)))
        self.assertEqual((first["stage"], first[self.connector._column_name(LONG_NAME)]), ("a;b", "kept"))
        self.assertEqual((second["email"], second["amount"], second["active"], second["birth"], second["createdate"]),
                         (None, None, None, date(1990, 1, 1), datetime(2020, 2, 29, 3, 30, 17, 123000)))
        self.assertEqual((third["amount"], third["birth"], third["createdate"]),
                         (None, None, datetime(2020, 2, 29, 3, 30, 17)))

    def test_streams_every_page_once_in_bounded_batches(self):
        self.portal.records = {str(key): {"email": f"{key}@example.test"} for key in range(1, 251)}
        batches = list(self.connector.stream_batch("contacts", batch_size=120))
        self.assertEqual([len(batch) for batch in batches], [120, 120, 10])
        self.assertEqual([row[0] for batch in batches for row in batch], list(range(1, 251)))
        self.assertEqual(self.connector.count_table_rows("contacts"), 250)
        # Property names travel in the body, never in the URL.
        self.assertTrue(all(query.get("properties", "hs_object_id") == "hs_object_id"
                            for _, _, query, _ in self.portal.requests))

    def test_empty_object_yields_nothing(self):
        self.assertEqual(self.rows(), [])
        self.assertEqual(self.connector.count_table_rows("contacts"), 0)

    def test_platform_batch_size_is_capped(self):
        self.portal.records = {str(key): {} for key in range(1, 251)}
        with patch.object(hubspot, "MAX_BATCH_ROWS", 200):
            self.assertEqual([len(batch) for batch in self.connector.stream_batch("contacts", 100_000)], [200, 50])

    def test_record_deleted_during_the_sync_is_skipped(self):
        self.portal.records = {"1": {}, "2": {}, "3": {}}
        self.portal.deleted = {"2"}
        self.assertEqual([row["hs_object_id"] for row in self.rows()], [1, 3])

    def test_record_merged_during_the_sync_is_read_once(self):
        self.portal.records = {str(key): {} for key in range(1, 151)}
        self.portal.merged = {"2": "3", "4": "150"}  # Survivor on the same page, then on a later one.
        self.assertEqual([row["hs_object_id"] for row in self.rows()],
                         [key for key in range(1, 151) if key not in (2, 4)])

    def test_transient_failure_in_the_middle_of_a_stream_is_retried_without_duplicates(self):
        self.portal.records = {str(key): {} for key in range(1, 301)}
        stream = self.connector.stream_batch("contacts", batch_size=100)
        rows = list(next(stream))
        self.portal.failures = [(502, {}, {}), (429, {"policyName": "TEN_SECONDLY_ROLLING"}, {})]
        for batch in stream:
            rows.extend(batch)
        self.assertEqual([row[0] for row in rows], list(range(1, 301)))

    def test_retry_after_is_honoured_and_capped(self):
        for header, expected in (("3", 3), ("10000", 30), ("later", None)):
            with self.subTest(header=header), patch.object(hubspot.time, "sleep") as sleep:
                self.portal.failures = [(429, {}, {"Retry-After": header})]
                self.connector.count_table_rows("contacts")
                self.assertEqual(max(call.args[0] for call in sleep.call_args_list), expected or 0)

    def test_permanent_errors_are_not_retried(self):
        for status, body in ((400, {}), (401, {}), (429, {"policyName": "DAILY", "message": "daily limit"})):
            with self.subTest(status=status):
                self.portal.requests.clear()
                self.portal.failures = [(status, body, {})]
                with self.assertRaises(hubspot.HubspotError):
                    self.connector.count_table_rows("contacts")
                self.assertEqual(len(self.portal.requests), 1)

    def test_retries_are_bounded(self):
        self.connector.max_connection_retries = 2
        self.portal.failures = [(503, {}, {})] * 10
        with self.assertRaises(hubspot.HubspotError):
            self.connector.count_table_rows("contacts")
        self.assertEqual(len(self.portal.requests), 3)

    def test_missing_scope_names_the_scope_to_grant(self):
        self.portal.denied = {"tickets"}
        with self.assertRaisesRegex(PermissionError, "'tickets'"):
            self.connector.get_connection_columns("tickets")

    def test_unknown_object_never_reaches_the_network(self):
        for name in ("../../account-info", "Contacts", "quotes"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "Unsupported HubSpot object"):
                self.connector.extract_table_schema(name)
        self.assertEqual(self.portal.requests, [])

    def test_columns_stay_fixed_within_one_sync(self):
        self.portal.records = {"1": {"late": "x"}}
        schema = self.connector.extract_table_schema("contacts")
        self.portal.properties.append(prop("late"))
        self.assertEqual(len(next(self.connector.stream_batch("contacts"))[0]), len(schema))


class NumericReconciliation(unittest.TestCase):
    def test_added_numeric_columns_match_created_ones(self):
        kind = PostgresConnector._reconciliation_column_type
        self.assertEqual(kind({"type": "NUMERIC"}), "NUMERIC")
        self.assertEqual(kind({"type": "numeric"}), "DOUBLE PRECISION")


if __name__ == "__main__":
    unittest.main()
