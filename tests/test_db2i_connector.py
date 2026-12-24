"""Db2 for IBM i: catalog queries on SQLite, value conversion on a real JVM."""
import importlib
import inspect
import sqlite3
import unittest
from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock, patch

from ddp_connectors.connectors_factory import ConnectorFactory
from ddp_connectors.database_connectors.postgres_connector import PostgresConnector

SETTINGS = {"host": "ibmi.test", "user": "reader", "password": "secret", "port": None, "database": "prodlib"}

CATALOG = """
ATTACH ':memory:' AS QSYS2;
ATTACH ':memory:' AS PRODLIB;
ATTACH ':memory:' AS ARCHIVE;
CREATE TABLE QSYS2.SYSSCHEMAS (SCHEMA_NAME);
INSERT INTO QSYS2.SYSSCHEMAS VALUES ('PRODLIB'), ('ARCHIVE'), ('QGPL'), ('SYSTOOLS');
CREATE TABLE QSYS2.SYSTABLES (TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE);
INSERT INTO QSYS2.SYSTABLES VALUES ('PRODLIB', 'CLIENT', 'P'), ('ARCHIVE', 'CLIENT', 'T'), ('PRODLIB', 'CLIENTV', 'V');
CREATE TABLE QSYS2.SYSCOLUMNS (TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION, COLUMN_NAME, DATA_TYPE, LENGTH,
                               IS_NULLABLE, COLUMN_DEFAULT);
INSERT INTO QSYS2.SYSCOLUMNS VALUES
  ('PRODLIB', 'CLIENT', 1, 'ID', 'INTEGER', 4, 'N', NULL),
  ('PRODLIB', 'CLIENT', 2, 'NOM', 'VARG', 50, 'Y', NULL),
  ('PRODLIB', 'CLIENT', 3, 'SCAN', 'VARBIN', 90, 'Y', NULL),
  ('PRODLIB', 'CLIENT', 4, 'MAJ', 'TIMESTMP', 10, 'Y', NULL),
  ('ARCHIVE', 'CLIENT', 1, 'OLD_ID', 'INTEGER', 4, 'N', NULL);
CREATE TABLE QSYS2.SYSCST (CONSTRAINT_SCHEMA, CONSTRAINT_NAME, CONSTRAINT_TYPE, TABLE_SCHEMA, TABLE_NAME);
INSERT INTO QSYS2.SYSCST VALUES ('PRODLIB', 'PK_CLIENT', 'PRIMARY KEY', 'PRODLIB', 'CLIENT');
CREATE TABLE QSYS2.SYSKEYCST (CONSTRAINT_SCHEMA, CONSTRAINT_NAME, TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME,
                              ORDINAL_POSITION);
INSERT INTO QSYS2.SYSKEYCST VALUES ('PRODLIB', 'PK_CLIENT', 'PRODLIB', 'CLIENT', 'ID', 1);
CREATE TABLE QSYS2.SYSINDEXES (INDEX_SCHEMA, INDEX_NAME, TABLE_SCHEMA, TABLE_NAME, IS_UNIQUE);
INSERT INTO QSYS2.SYSINDEXES VALUES ('PRODLIB', 'IX_NOM', 'PRODLIB', 'CLIENT', 'D'),
                                    ('ARCHIVE', 'IX_OLD', 'ARCHIVE', 'CLIENT', 'U');
CREATE TABLE QSYS2.SYSKEYS (INDEX_SCHEMA, INDEX_NAME, COLUMN_NAME, ORDINAL_POSITION);
INSERT INTO QSYS2.SYSKEYS VALUES ('PRODLIB', 'IX_NOM', 'NOM', 1), ('ARCHIVE', 'IX_OLD', 'OLD_ID', 1);
CREATE TABLE PRODLIB.CLIENT (ID, NOM, SCAN, MAJ);
INSERT INTO PRODLIB.CLIENT VALUES (1, 'A', NULL, '2026-01-01'), (2, NULL, NULL, '2026-02-01');
CREATE TABLE ARCHIVE.CLIENT (OLD_ID);
INSERT INTO ARCHIVE.CLIENT VALUES (9);
"""


class SchemaContractTests(unittest.TestCase):
    def test_every_sql_connector_accepts_the_source_schema(self):
        """The services pass schema= to each of these methods, whatever the database."""
        connectors = {
            "db2i_connector": "Db2iConnector", "informix_connector": "InformixConnector",
            "mysql_connector": "MySQLConnector", "oracle_connector": "OracleConnector",
            "postgres_connector": "PostgresConnector", "sql_server_connector": "SqlServerConnector",
        }
        methods = ("get_connection_tables", "get_connection_columns", "extract_table_schema", "extract_data_batch",
                   "fetch_batch", "stream_batch", "count_table_rows", "get_min_max_date", "fetch_deltas",
                   "get_table_indexes")
        for module, name in connectors.items():
            connector = getattr(importlib.import_module(f"ddp_connectors.database_connectors.{module}"), name)
            for method in methods:
                with self.subTest(connector=name, method=method):
                    self.assertIn("schema", inspect.signature(getattr(connector, method)).parameters)


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.database = sqlite3.connect(":memory:")
        self.addCleanup(self.database.close)
        self.database.executescript(CATALOG)
        self.connector = self.create()

    def create(self, **settings):
        connector = ConnectorFactory().create_connector("db2i", {**SETTINGS, **settings})
        connector._open_connection = lambda: SimpleNamespace(cursor=self.database.cursor, close=lambda: None)
        return connector

    def test_names_are_folded_to_the_catalog_case(self):
        self.assertEqual(self.connector.get_default_schema(), "PRODLIB")
        self.assertEqual(self.create(schema=" archive ").get_default_schema(), "ARCHIVE")
        self.assertIsNone(self.create(database="").get_default_schema())
        self.assertEqual(self.connector.resolve_schema_and_table("client"), ("PRODLIB", "CLIENT"))
        self.assertEqual(self.connector.resolve_schema_and_table("client", schema="archive"), ("ARCHIVE", "CLIENT"))
        self.assertEqual(self.connector.qualify_table_name("client", schema="archive"), "ARCHIVE.CLIENT")

    def test_libraries_and_tables_exclude_system_objects_and_views(self):
        self.assertEqual(self.connector.get_connection_schemas(), ["ARCHIVE", "PRODLIB"])
        self.assertEqual(self.connector.get_connection_tables(schema="PRODLIB"), ["CLIENT"])

    def test_schema_selects_the_library_everywhere(self):
        self.assertEqual(self.connector.count_table_rows("CLIENT", schema="PRODLIB"), 2)
        self.assertEqual(self.connector.count_table_rows("CLIENT", schema="ARCHIVE"), 1)
        self.assertEqual(self.connector.count_table_rows("CLIENT"), 2)
        self.assertEqual(list(self.connector.stream_batch(None, "CLIENT", schema="ARCHIVE")), [[(9,)]])
        self.assertEqual(list(self.connector.stream_batch(None, "ARCHIVE.CLIENT")), [[(9,)]])
        self.assertEqual(self.connector.get_min_max_date("CLIENT", "MAJ", schema="PRODLIB"),
                         ("2026-01-01", "2026-02-01"))
        self.assertEqual([c["name"] for c in self.connector.get_connection_columns("CLIENT", schema="ARCHIVE")],
                         ["OLD_ID"])
        self.assertEqual(self.connector.get_table_indexes("CLIENT", schema="ARCHIVE"),
                         [{"name": "IX_OLD", "unique": True, "primary": False, "columns": ["OLD_ID"]}])
        self.assertEqual(self.connector.get_table_indexes("client", schema="prodlib"),
                         [{"name": "PK_CLIENT", "unique": True, "primary": True, "columns": ["ID"]},
                          {"name": "IX_NOM", "unique": False, "primary": False, "columns": ["NOM"]}])

    def test_nullable_columns_stay_nullable_in_the_created_table(self):
        columns = self.connector.extract_table_schema("CLIENT", schema="PRODLIB")
        self.assertEqual([(c["name"], c["type"], c["nullable"], c["primary_key"]) for c in columns],
                         [("ID", "INTEGER", "NO", "YES"), ("NOM", "VARCHAR", "YES", "NO"),
                          ("SCAN", "BYTEA", "YES", "NO"), ("MAJ", "TIMESTAMP", "YES", "NO")])
        create, _ = PostgresConnector("h", "u", "p", 1, "d", "public").build_create_table_statement("client", "s", columns)
        self.assertIn('"ID" INTEGER NOT NULL', create)
        self.assertIn('"NOM" VARCHAR(50),', create)

    def test_paged_reads_use_the_selected_library(self):
        cursor = Mock(description=[("ID",)])
        cursor.fetchall.return_value = [(1,)]
        self.connector._open_connection = lambda: Mock(cursor=Mock(return_value=cursor))
        self.assertEqual(self.connector.extract_data_batch("client", 5, 10, schema="archive"), [{"ID": "1"}])
        cursor.execute.assert_called_once_with(
            'SELECT * FROM "ARCHIVE"."CLIENT" OFFSET 5 ROWS FETCH FIRST 10 ROWS ONLY')
        with self.assertRaises(ValueError):
            self.connector.extract_data_batch("client", filters=[{"field": "ID"}])


class JdbcTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import jpype
        try:
            jpype.getDefaultJVMPath()
        except jpype.JVMNotFoundException as error:
            raise unittest.SkipTest(f"Java is not installed: {error}")
        from ddp_connectors.database_connectors import jdbc_types
        if not jpype.isJVMStarted():
            jpype.startJVM(convertStrings=True)
        cls.jdbc, cls.java = jdbc_types, jpype.java

    def connection(self, jconn=None):
        """Our connection class around a stub, as if the driver had just connected."""
        with patch("jaydebeapi.connect", return_value=SimpleNamespace(jconn=jconn)) as connect:
            connection = self.jdbc.connect("driver", "url", ["u", "p"], "jar")
        connect.assert_called_once_with("driver", "url", ["u", "p"], "jar")
        return connection

    def read(self, columns):
        """Read one row per value through a real java.sql.ResultSet."""
        metadata = self.java.lang.Class.forName("javax.sql.rowset.RowSetMetaDataImpl").getDeclaredConstructor().newInstance()
        metadata.setColumnCount(len(columns))
        for index, (kind, _) in enumerate(columns, 1):
            metadata.setColumnType(index, getattr(self.java.sql.Types, kind))
            metadata.setColumnName(index, f"C{index}")
        rows = self.java.lang.Class.forName("javax.sql.rowset.RowSetProvider").getMethod("newFactory").invoke(None)
        rows = rows.createCachedRowSet()
        rows.setMetaData(metadata)
        rows.moveToInsertRow()
        for index, (_, value) in enumerate(columns, 1):
            rows.updateNull(index) if value is None else rows.updateObject(index, value)
        rows.insertRow()
        rows.moveToCurrentRow()
        rows.beforeFirst()
        cursor = self.connection().cursor()
        cursor._rs, cursor._meta = rows, metadata
        return cursor.fetchone()

    def test_values_are_exact_native_python_objects(self):
        sql, big = self.java.sql, self.java.math.BigDecimal
        cases = [
            ("TIMESTAMP", sql.Timestamp.valueOf("2026-01-02 03:04:05.005"), datetime(2026, 1, 2, 3, 4, 5, 5000)),
            ("TIMESTAMP", sql.Timestamp.valueOf("2026-01-02 03:04:05.123456789"),
             datetime(2026, 1, 2, 3, 4, 5, 123456)),
            ("TIMESTAMP", sql.Timestamp.valueOf("0001-01-01 00:00:00"), datetime(1, 1, 1)),
            ("DATE", sql.Date.valueOf("9999-12-31"), date(9999, 12, 31)),
            ("DECIMAL", big("12345678901234567890123456789.12"), Decimal("12345678901234567890123456789.12")),
            ("NUMERIC", big("1234567890123456789012345"), 1234567890123456789012345),
            ("BIGINT", self.java.lang.Long(9007199254740993), 9007199254740993),
            ("CHAR", "é\x00\x00", "é"),
        ]
        row = self.read([(kind, value) for kind, value, _ in cases])
        for (kind, _, expected), value in zip(cases, row):
            with self.subTest(kind=kind, expected=expected):
                self.assertEqual(value, expected)
                self.assertIs(type(value), type(expected))
        self.assertEqual(self.read([(kind, None) for kind, _, _ in cases]), (None,) * len(cases))

    def test_binary_and_boolean_values(self):
        results = Mock()
        results.getBytes.return_value = self.java.lang.String("é").getBytes("UTF-8")
        results.getObject.return_value = self.java.lang.Boolean(True)
        converters = self.connection()._converters
        types = self.java.sql.Types
        self.assertEqual(converters.get(types.BLOB)(results, 1), "é".encode())
        self.assertIs(converters.get(types.BOOLEAN)(results, 1), True)

    def test_parameters_reach_the_driver_as_java_values(self):
        statement = Mock()
        statement.execute.return_value = False
        cursor = self.connection(Mock(prepareStatement=Mock(return_value=statement))).cursor()
        cursor.execute("SELECT 1", [datetime(2026, 1, 1, 1, 2, 3, 5000), date(2026, 1, 1), Decimal("1.10"), 5, "x"])
        bound = [call.args[1] for call in statement.setObject.call_args_list]
        self.assertEqual([str(value) for value in bound],
                         ["2026-01-01 01:02:03.005", "2026-01-01", "1.10", "5", "x"])
        self.assertEqual([type(value).__name__ for value in bound[:3]],
                         ["java.sql.Timestamp", "java.sql.Date", "java.math.BigDecimal"])

    def test_connection_options(self):
        connector = ConnectorFactory().create_connector("db2i", {**SETTINGS, "port": 8471})
        with patch("jaydebeapi.connect", return_value=SimpleNamespace(jconn=None)) as connect:
            connector._open_connection()
        url = connect.call_args.args[1]
        self.assertTrue(url.startswith("jdbc:as400://ibmi.test;"))
        self.assertEqual(set(url.split(";")[1:]), {
            "prompt=false", "translate binary=true", "date format=iso", "time format=iso",
            "libraries=PRODLIB", "portNumber=8471"})


if __name__ == "__main__":
    unittest.main()
