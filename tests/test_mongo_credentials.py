"""S-4: MongoDB credentials with reserved URI characters are escaped, and no failure discloses them.

Synthetic values only. LS-M4 needs a disposable MongoDB with authentication and runs only when
M4_MONGO_HOST / M4_MONGO_USER / M4_MONGO_PASSWORD are set.
"""
import functools
import os
import re
import warnings

import pytest
from loguru import logger
from pymongo import MongoClient
from pymongo.uri_parser import parse_uri

from ddp_connectors.database_connectors import mongo_connector
from ddp_connectors.database_connectors.mongo_connector import MongoConnector

# Every 3-character window holds a letter that ordinary log text would not, so a fragment match means a leak.
PASSWORD = "Qz/Xk?Jw#Vb[Ny]Hm@Pq:Rt%Lc+Gd&Fs Wé9"
USER = "Admin:Ux@Kv/"
RESERVED = ["/", "?", "#", "[", "]", "@", ":", "%", "+", "&", " ", "é"]


def fragments(secret):
    return {secret[i:i + 3] for i in range(len(secret) - 2)}


def assert_no_leak(text, secret=PASSWORD):
    assert secret not in text
    leaked = [f for f in fragments(secret) if f in text]
    assert not leaked, leaked
    assert not re.search(r"mongodb://[^\s/]*@", text), "credential-bearing URI"


class Recorder:
    def __init__(self, uri, **kwargs):
        self.uri = uri


@pytest.fixture
def recorded(monkeypatch):
    monkeypatch.setattr(mongo_connector, "MongoClient", Recorder)

    def build(user, password, host="mongo.test.invalid", port=27017, database="TESTDB"):
        return MongoConnector(host, user, password, port, database).get_connection().uri
    return build


@pytest.mark.parametrize("char", RESERVED)
def test_m1_each_reserved_character_round_trips(recorded, char):
    user, password = f"TESTu{char}x", f"SYNTHp{char}y"
    parsed = parse_uri(recorded(user, password))
    assert (parsed["username"], parsed["password"]) == (user, password)
    assert parsed["nodelist"] == [("mongo.test.invalid", 27017)]
    assert parsed["database"] == "TESTDB"
    assert parsed["options"]["authSource"] == "admin"


def test_m1_all_reserved_characters_together(recorded):
    parsed = parse_uri(recorded(USER, PASSWORD))
    assert (parsed["username"], parsed["password"]) == (USER, PASSWORD)
    assert parsed["options"]["authSource"] == "admin"


@pytest.mark.parametrize("user,password", [("", "SYNTHp"), ("TESTu", ""), (None, None)])
def test_m2_no_credentials_uri_is_unchanged(recorded, user, password):
    assert recorded(user, password) == "mongodb://mongo.test.invalid:27017/TESTDB"


def test_m2_plain_credentials_uri_is_unchanged(recorded):
    assert recorded("TESTu", "SYNTHp") == "mongodb://TESTu:SYNTHp@mongo.test.invalid:27017/TESTDB?authSource=admin"


@pytest.fixture
def captured(monkeypatch, capfd):
    """Everything a failure can print: loguru, Python warnings, stdout/stderr."""
    lines = []
    sink = logger.add(lambda m: lines.append(str(m)), level="DEBUG")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        yield lambda: "\n".join(lines + [str(w.message) for w in caught] + list(capfd.readouterr()))
    logger.remove(sink)


def fast_client(monkeypatch):
    # Real driver; only the server-selection wait is shortened so an unreachable host fails quickly.
    monkeypatch.setattr(mongo_connector, "MongoClient",
                        functools.partial(MongoClient, serverSelectionTimeoutMS=300, connectTimeoutMS=300))


def test_m3_unreachable_host_discloses_nothing(monkeypatch, captured):
    fast_client(monkeypatch)
    connector = MongoConnector("mongo.test.invalid", USER, PASSWORD, 27017, "TESTDB")
    assert connector.ping() is False
    try:
        list(connector.stream_batch("TESTcoll", batch_size=2))
    except Exception as exc:  # P0: the stream raises; its text must not carry the secret either
        text = repr(exc) + str(exc)
    else:
        pytest.fail("stream_batch must raise on an unreachable host")
    assert_no_leak(text + captured())


@pytest.mark.parametrize("host,port,password", [
    ("", 27017, PASSWORD),
    ("mongo.test.invalid", "TESTport", PASSWORD),
    ("mongo.test.invalid", 27017, "%zz" + PASSWORD),
])
def test_m5_malformed_values_disclose_nothing(monkeypatch, captured, host, port, password):
    fast_client(monkeypatch)
    connector = MongoConnector(host, USER, password, port, "TESTDB")
    assert connector.ping() is False
    try:
        connector.get_connection().close()
        text = ""
    except Exception as exc:
        text = repr(exc) + str(exc)
    assert_no_leak(text + captured(), password)


M4 = {k: os.environ.get(f"M4_MONGO_{k}") for k in ("HOST", "USER", "PASSWORD")}


@pytest.mark.skipif(not all(M4.values()), reason="needs a disposable MongoDB with authentication")
def test_m4_real_server_with_reserved_characters(monkeypatch, captured):
    fast_client(monkeypatch)
    right = MongoConnector(M4["HOST"], M4["USER"], M4["PASSWORD"], 27017, "admin")
    assert right.ping() is True
    wrong = MongoConnector(M4["HOST"], M4["USER"], PASSWORD, 27017, "admin")
    assert wrong.ping() is False
    text = captured()
    assert_no_leak(text)
    assert_no_leak(text, M4["PASSWORD"])
