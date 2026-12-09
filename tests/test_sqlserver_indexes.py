"""SQL Server index discovery stays compatible with SQL Server 2016 (compat 130)."""
import inspect
import re
import unittest
from unittest.mock import MagicMock, patch

from ddp_connectors.database_connectors import sql_server_connector
from ddp_connectors.database_connectors.sql_server_connector import SqlServerConnector

# Built-ins introduced after SQL Server 2016 (13.x).
POST_2016_FUNCTIONS = ("STRING_AGG", "CONCAT_WS", "TRANSLATE", "TRIM", "GREATEST",
                       "LEAST", "DATETRUNC", "DATE_BUCKET", "GENERATE_SERIES",
                       "APPROX_COUNT_DISTINCT", "JSON_OBJECT", "JSON_ARRAY",
                       "STRING_SPLIT_ORDINAL", "WITHIN GROUP")


class SqlServerIndexTests(unittest.TestCase):
    def setUp(self):
        self.connector = SqlServerConnector("host", "user", "password", 1433, "db")
        self.cursor = MagicMock()
        connection = MagicMock()
        connection.cursor.return_value = self.cursor
        patcher = patch.object(SqlServerConnector, "_open_connection", return_value=connection)
        self.open_connection = patcher.start()
        self.addCleanup(patcher.stop)

    def _indexes(self, rows, table="agent", schema=None):
        self.cursor.fetchall.return_value = rows
        return self.connector.get_table_indexes(table, schema)

    def test_groups_one_row_per_key_column_in_query_order(self):
        rows = [
            ("PK_agent", True, True, "numaffil"),
            ("PK_agent", True, True, "numcomp"),
            ("UX_agent_email", True, False, "email"),
            ("IX_agent_sex_datnaiss", False, False, "sexagent"),
            ("IX_agent_sex_datnaiss", False, False, "datnaiss"),
        ]
        self.assertEqual(self._indexes(rows), [
            {"name": "PK_agent", "unique": True, "primary": True, "columns": ["numaffil", "numcomp"]},
            {"name": "UX_agent_email", "unique": True, "primary": False, "columns": ["email"]},
            {"name": "IX_agent_sex_datnaiss", "unique": False, "primary": False,
             "columns": ["sexagent", "datnaiss"]},
        ])

    def test_primary_key_implies_unique_and_flags_are_booleans(self):
        result = self._indexes([("PK_x", 0, 1, "id")])
        self.assertEqual(result, [{"name": "PK_x", "unique": True, "primary": True, "columns": ["id"]}])
        self.assertIs(result[0]["unique"], True)

    def test_empty_table_and_blank_columns(self):
        self.assertEqual(self._indexes([]), [])
        self.assertEqual(self._indexes([("IX_blank", False, False, None),
                                        ("IX_blank", False, False, "  ")]), [])

    def test_column_names_with_commas_are_kept_whole(self):
        result = self._indexes([("IX_odd", False, False, "a,b")])
        self.assertEqual(result[0]["columns"], ["a,b"])

    def test_query_is_2016_compatible_and_keeps_filters(self):
        self._indexes([], table="dbo.customer")
        sql, params = self.cursor.execute.call_args.args
        self.assertEqual(params, ("dbo", "customer"))
        upper = " ".join(sql.upper().split())
        self.assertNotIn("STRING_AGG", upper)
        self.assertNotIn("GROUP BY", upper)
        for clause in ("I.IS_HYPOTHETICAL = 0", "I.TYPE_DESC IN ('CLUSTERED', 'NONCLUSTERED')",
                       "IC.IS_INCLUDED_COLUMN = 0", "IC.KEY_ORDINAL > 0", "O.TYPE = 'U'",
                       "I.NAME IS NOT NULL",
                       "ORDER BY I.IS_PRIMARY_KEY DESC, I.IS_UNIQUE DESC, I.NAME, IC.KEY_ORDINAL"):
            self.assertIn(clause, upper)

    def test_default_schema_is_dbo(self):
        self._indexes([], table="customer")
        self.assertEqual(self.cursor.execute.call_args.args[1], ("dbo", "customer"))

    def test_reads_through_owned_retry_path(self):
        self._indexes([])
        self.open_connection.assert_called_once()
        self.cursor.close.assert_called_once()

    def test_no_sqlserver_query_uses_post_2016_builtins(self):
        source = inspect.getsource(sql_server_connector).upper()
        for name in POST_2016_FUNCTIONS:
            with self.subTest(function=name):
                self.assertIsNone(re.search(r"\b" + name.replace(" ", r"\s+") + r"\s*\(", source))


if __name__ == "__main__":
    unittest.main()
