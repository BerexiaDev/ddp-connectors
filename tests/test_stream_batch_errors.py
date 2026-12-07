"""stream_batch raises extraction errors instead of ending the stream as if the table were done.

Fake cursors and clients only: no database needed.
"""
import pytest

from ddp_connectors.database_connectors.db2i_connector import Db2iConnector
from ddp_connectors.database_connectors.informix_connector import InformixConnector
from ddp_connectors.database_connectors.mongo_connector import MongoConnector
from ddp_connectors.database_connectors.mysql_connector import MySQLConnector
from ddp_connectors.database_connectors.oracle_connector import OracleConnector
from ddp_connectors.database_connectors.sql_server_connector import SqlServerConnector

BATCHES = [[(1, "a"), (2, "b")], [(3, "c")]]


class DriverError(Exception):
    pass


class FakeCursor:
    def __init__(self, batches, fail_on_execute=False, fail_at_fetch=None):
        self.batches = list(batches)
        self.fail_on_execute = fail_on_execute
        self.fail_at_fetch = fail_at_fetch
        self.fetches = 0
        self.closed = False
        self.error = DriverError("boom")

    def execute(self, sql, *args):
        if self.fail_on_execute:
            raise self.error

    def fetchmany(self, size):
        if self.fetches == self.fail_at_fetch:
            raise self.error
        self.fetches += 1
        return self.batches.pop(0) if self.batches else []

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.closed = False

    def cursor(self, **kwargs):
        return self._cursor

    def close(self):
        self.closed = True


def sql_server(): return SqlServerConnector("h", "u", "p", 1433, "db")
def informix(): return InformixConnector("h", "u", "p", 9088, "db", "onsoctcp", "en_US.819")
def db2i(): return Db2iConnector("h", "u", "p", 446, "db", "LIB")


def mysql():
    c = MySQLConnector("h", "u", "p", 3306, "db")
    c._get_table_column_metadata = lambda table, schema=None: []
    return c


def oracle(): return OracleConnector("h", "u", "p", 1521, "db", "S")


# Connectors that read from a cursor the caller passes in.
CURSOR_VENDORS = [sql_server, informix, db2i, mysql, oracle]


def stream(make, cursor):
    return make().stream_batch(cursor, "t", batch_size=2)


@pytest.mark.parametrize("make", CURSOR_VENDORS)
def test_error_mid_stream_raises_after_yielded_batches(make):
    cursor = FakeCursor(BATCHES, fail_at_fetch=1)
    got = []
    with pytest.raises(DriverError) as raised:
        for batch in stream(make, cursor):
            got.append(list(batch))
    assert got == [BATCHES[0]]
    assert raised.value is cursor.error
    assert not cursor.closed  # caller's cursor is left to the caller


@pytest.mark.parametrize("make", CURSOR_VENDORS)
def test_error_before_first_batch_raises(make):
    cursor = FakeCursor(BATCHES, fail_on_execute=True)
    got = []
    with pytest.raises(DriverError):
        for batch in stream(make, cursor):
            got.append(batch)
    assert got == []
    assert not cursor.closed


@pytest.mark.parametrize("make", CURSOR_VENDORS)
def test_success_yields_every_batch(make):
    cursor = FakeCursor(BATCHES)
    assert [list(b) for b in stream(make, cursor)] == BATCHES
    assert not cursor.closed


# Oracle and MySQL open and close their own connection when no cursor is passed.
@pytest.mark.parametrize("make", [mysql, oracle])
@pytest.mark.parametrize("fail_at_fetch", [None, 1])
def test_managed_connection_closed_on_success_and_error(make, fail_at_fetch):
    cursor = FakeCursor(BATCHES, fail_at_fetch=fail_at_fetch)
    conn = FakeConnection(cursor)
    connector = make()
    connector.get_connection = lambda: conn
    got = []
    if fail_at_fetch is None:
        got = [list(b) for b in connector.stream_batch(None, "t", batch_size=2)]
        assert got == BATCHES
    else:
        with pytest.raises(DriverError):
            for batch in connector.stream_batch(None, "t", batch_size=2):
                got.append(list(batch))
        assert got == [BATCHES[0]]
    assert cursor.closed and conn.closed


@pytest.mark.parametrize("make", [mysql, oracle])
def test_managed_connection_failure_propagates(make):
    connector = make()

    def refuse():
        raise DriverError("cannot connect")

    connector.get_connection = refuse
    with pytest.raises(DriverError):
        list(connector.stream_batch(None, "t", batch_size=2))


# MongoDB
DOCS = [{"_id": 1}, {"_id": 2}, {"_id": 3}]


class FakeMongoClient:
    def __init__(self, find):
        self._find = find
        self.closed = False

    def __getitem__(self, name):
        return self

    def find(self, **kwargs):
        return self._find()

    def close(self):
        self.closed = True


def mongo(find):
    c = MongoConnector("h", "u", "p", 27017, "db")
    client = FakeMongoClient(find)
    c.get_connection = lambda: client
    c._relational_schema = lambda table: []
    c._project_document = lambda doc, schema: (doc["_id"],)
    return c, client


def test_mongo_error_mid_stream_raises_after_yielded_batches():
    error = DriverError("cursor lost")

    def find():
        yield from DOCS[:2]
        raise error

    connector, client = mongo(find)
    got = []
    with pytest.raises(DriverError) as raised:
        for batch in connector.stream_batch("c", batch_size=2):
            got.append(batch)
    assert got == [[(1,), (2,)]]
    assert raised.value is error
    assert client.closed


def test_mongo_error_before_first_batch_raises():
    def find():
        raise DriverError("find refused")

    connector, client = mongo(find)
    with pytest.raises(DriverError):
        list(connector.stream_batch("c", batch_size=2))
    assert client.closed


def test_mongo_success_yields_every_batch():
    connector, client = mongo(lambda: iter(DOCS))
    assert list(connector.stream_batch("c", batch_size=2)) == [[(1,), (2,)], [(3,)]]
    assert client.closed
