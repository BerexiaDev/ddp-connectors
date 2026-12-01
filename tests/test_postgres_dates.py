"""Dates Python can't hold are read as None instead of failing the whole query (ACAPSDK-69).

Needs a PostgreSQL server: set PG_TEST_HOST (and PG_TEST_USER / PG_TEST_PASSWORD / PG_TEST_DB if not postgres).
"""
import os
from datetime import date, datetime

import pytest

from ddp_connectors.database_connectors.postgres_connector import PostgresConnector

pytestmark = pytest.mark.skipif(not os.getenv("PG_TEST_HOST"), reason="PG_TEST_HOST not set")


def connect():
    return PostgresConnector(
        os.getenv("PG_TEST_HOST"), os.getenv("PG_TEST_USER", "postgres"), os.getenv("PG_TEST_PASSWORD", "postgres"),
        5432, os.getenv("PG_TEST_DB", "postgres"), "public",
    ).get_connection()


def fetch(sql):
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()


def test_dates_python_cannot_hold_are_none():
    assert fetch(
        "SELECT '0001-01-01 BC'::date, '0001-01-01 00:00:00 BC'::timestamp, "
        "'0001-01-01 00:00:00+00 BC'::timestamptz, '10000-01-01'::timestamp"
    ) == (None, None, None, None)


def test_other_values_are_read_as_before():
    d, ts, inf, tz, null = fetch(
        "SELECT '2024-02-29'::date, '0001-01-01 00:00:00'::timestamp, 'infinity'::timestamp, "
        "'2024-02-29 10:30:00+00'::timestamptz, NULL::date"
    )
    assert (d, ts, inf, null) == (date(2024, 2, 29), datetime(1, 1, 1), datetime.max, None)
    assert tz.year == 2024 and tz.tzinfo is not None


def test_one_bad_row_does_not_fail_the_query():
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT d FROM (VALUES ('2020-01-01'::timestamp), ('0001-01-01 BC'::timestamp)) v(d)")
        assert cur.fetchall() == [(datetime(2020, 1, 1),), (None,)]
