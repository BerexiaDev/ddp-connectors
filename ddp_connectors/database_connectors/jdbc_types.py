"""Exact value conversion between JDBC and Python, on top of jaydebeapi.

jaydebeapi 1.2.3 returns dates as text, turns .005 seconds into .500, rounds
decimals through a double, hands back Java objects for BIGINT/CLOB/BLOB and
cannot bind a Python date, datetime or Decimal. This module replaces its
converters and its parameter binding, and nothing else.

Import it lazily: it needs jaydebeapi and JPype.
"""
from datetime import date, datetime
from decimal import Decimal

import jaydebeapi
import jpype


def _text(value):
    # PostgreSQL text cannot hold NUL, which IBM i uses to pad unset characters.
    return str(value).replace("\x00", "")


def _decimal(value):
    number = Decimal(str(value.toPlainString()))
    return int(number) if value.scale() <= 0 else number


def _timestamp(value):
    # "yyyy-mm-dd hh:mm:ss.f[ffffffff]"; Python keeps microseconds.
    base, _, fraction = str(value.toString()).partition(".")
    return datetime.strptime(base, "%Y-%m-%d %H:%M:%S").replace(
        microsecond=int(fraction[:6].ljust(6, "0") or 0))


def _date(value):
    return date.fromisoformat(str(value.toString())[:10])


def _reader(getter, convert):
    def read(result_set, column):
        value = getattr(result_set, getter)(column)
        return None if value is None else convert(value)
    return read


_TEXT = _reader("getString", _text)
_NUMBER = _reader("getObject", int)
_FLOAT = _reader("getObject", float)
_DECIMAL = _reader("getBigDecimal", _decimal)
_BYTES = _reader("getBytes", bytes)
_BOOLEAN = _reader("getObject", bool)

# java.sql.Types name -> reader. Any other type is read as text.
_READERS = {
    "TINYINT": _NUMBER, "SMALLINT": _NUMBER, "INTEGER": _NUMBER, "BIGINT": _NUMBER,
    "REAL": _FLOAT, "FLOAT": _FLOAT, "DOUBLE": _FLOAT,
    "DECIMAL": _DECIMAL, "NUMERIC": _DECIMAL,
    "BOOLEAN": _BOOLEAN, "BIT": _BOOLEAN,
    "DATE": _reader("getDate", _date),
    "TIME": _reader("getTime", str),
    "TIMESTAMP": _reader("getTimestamp", _timestamp),
    "BINARY": _BYTES, "VARBINARY": _BYTES, "LONGVARBINARY": _BYTES, "BLOB": _BYTES,
}


def to_jdbc_parameter(value):
    """Return a value that PreparedStatement.setObject accepts."""
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            raise ValueError("JDBC timestamp parameters must not carry a timezone")
        return jpype.java.sql.Timestamp.valueOf(value.isoformat(sep=" "))
    if isinstance(value, date):
        return jpype.java.sql.Date.valueOf(value.isoformat())
    if isinstance(value, Decimal):
        return jpype.java.math.BigDecimal(str(value))
    if isinstance(value, (bytes, bytearray, memoryview)):
        return jpype.JArray(jpype.JByte)(bytes(value))
    return value


class JdbcCursor(jaydebeapi.Cursor):
    def _set_stmt_parms(self, prep_stmt, parameters):
        super()._set_stmt_parms(prep_stmt, [to_jdbc_parameter(value) for value in parameters])


class JdbcConnection(jaydebeapi.Connection):
    def cursor(self):
        return JdbcCursor(self, self._converters)


class _Converters(dict):
    def get(self, sql_type, default=None):
        return super().get(sql_type, _TEXT)


def connect(driver_class, url, credentials, jar):
    connection = jaydebeapi.connect(driver_class, url, credentials, jar)
    # Timestamps have no timezone. Java still routes them through the JVM's
    # zone, which would shift local times skipped by a clock change.
    zone = jpype.java.util.TimeZone
    zone.setDefault(zone.getTimeZone("UTC"))
    types = jpype.java.sql.Types
    converters = _Converters({int(getattr(types, name)): read for name, read in _READERS.items()})
    return JdbcConnection(connection.jconn, converters)
