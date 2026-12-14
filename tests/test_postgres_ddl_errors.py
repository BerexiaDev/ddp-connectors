"""Postgres DDL helpers must report failures and quote schema names."""
import unittest
from unittest.mock import Mock, patch

from loguru import logger

from ddp_connectors.connectors_factory import ConnectorFactory


class PostgresDdlErrorTests(unittest.TestCase):
    def setUp(self):
        sink = logger.add(lambda message: None)
        self.addCleanup(logger.remove, sink)
        self.connector = ConnectorFactory().create_connector('postgres', dict(
            host='localhost', port=5432, database='datamart', user='reader', password='unused'))

    def connection(self, error=None):
        connection = Mock()
        if error:
            connection.cursor.return_value.execute.side_effect = error
        return connection

    def test_schema_creation_quotes_the_name_as_an_identifier(self):
        connection = self.connection()
        with patch.object(self.connector, 'get_connection', return_value=connection):
            self.connector.create_schema_if_missing('ref_prod')
        statement = connection.cursor.return_value.execute.call_args[0][0]
        self.assertEqual(type(statement).__name__, 'Composed')
        self.assertIn("Identifier('ref_prod')", repr(statement))
        connection.commit.assert_called_once()
        connection.close.assert_called_once()

    def test_schema_creation_failure_is_raised_after_rollback(self):
        connection = self.connection(RuntimeError('permission denied for database'))
        with patch.object(self.connector, 'get_connection', return_value=connection):
            with self.assertRaises(RuntimeError):
                self.connector.create_schema_if_missing('ref_prod')
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()
        connection.close.assert_called_once()

    def test_table_creation_failure_is_raised_after_rollback(self):
        connection = self.connection(RuntimeError('relation already exists'))
        with patch.object(self.connector, 'get_connection', return_value=connection):
            with self.assertRaises(RuntimeError):
                self.connector.create_table_if_missing('client', 'CREATE TABLE "ref_prod"."client" (id int)')
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()
        connection.close.assert_called_once()

    def test_table_creation_success_commits(self):
        connection = self.connection()
        with patch.object(self.connector, 'get_connection', return_value=connection):
            self.connector.create_table_if_missing('client', 'CREATE TABLE x (id int)', 'CREATE INDEX i ON x (id)')
        self.assertEqual(connection.cursor.return_value.execute.call_count, 2)
        connection.commit.assert_called_once()


if __name__ == '__main__':
    unittest.main()
