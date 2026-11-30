"""Names in generated DDL are quoted with embedded double quotes escaped."""
from ddp_connectors.database_connectors.postgres_connector import PostgresConnector

EVIL = 'a" text); DROP TABLE x; --'


def connector():
    return object.__new__(PostgresConnector)  # building DDL needs no connection


def column(name, pk="NO", index="NO"):
    return {"name": name, "type": "TEXT", "nullable": "YES", "primary_key": pk, "is_index": index}


def test_create_table_escapes_every_name():
    create, index = connector().build_create_table_statement(EVIL, "imported_files", [column(EVIL, pk="YES", index="YES")])
    escaped = '"a"" text); DROP TABLE x; --"'
    assert create.count(escaped) == 3  # table, column, primary key
    assert '"' + EVIL + '"' not in create
    assert escaped in index


def test_plain_names_are_unchanged():
    create, _ = connector().build_create_table_statement("Clients", "imported_files", [column("Nom du client")])
    assert create == 'CREATE TABLE IF NOT EXISTS "imported_files"."Clients" (\n  "Nom du client" TEXT\n);'


def test_partitioned_table_escapes_the_partition_columns():
    create, _ = connector().build_create_partitioned_table_statement("t", "s", [column("id"), column("d")], EVIL, "id")
    assert 'PARTITION BY RANGE ("a"" text); DROP TABLE x; --")' in create
