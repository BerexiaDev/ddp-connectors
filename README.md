# Connectors Library

A unified Python database abstraction layer that provides a consistent interface for connecting to, extracting from, and managing multiple database systems. Built for ETL/ELT pipelines, data migrations, and cross-database operations.

---

## What This Library Does

DeepKube Connectors provides factory entries for **PostgreSQL**, **SQL Server**,
**IBM Informix**, **Oracle**, **MySQL**, **MongoDB**, **Db2 for IBM i**, and
read-only **HubSpot** and **SFTP**. Database capabilities vary by engine; SFTP uses the separate
file contract documented below.

The library is designed around these core goals:

- **Extract data** from any supported database using a unified interface
- **Inspect and convert schemas** across different database type systems
- **Manage database structures** (tables, indexes, primary keys, partitions)
- **Build complex queries** from structured JSON specifications
- **Track data changes** through CDC (Change Data Capture) mechanisms

---

## Architecture

### Factory Pattern

Use `ConnectorFactory().create_connector(type, settings)` with one of
`postgres`, `sqlserver`, `informix`, `oracle`, `mysql`, `mongo`, `db2i`,
`hubspot`, or `sftp`. Existing settings, constructor arguments and return types are preserved.

### PostgreSQL session labels (0.2.4)

```python
factory = ConnectorFactory(application_name="ddp-api:source_read")
connector = factory.create_connector("postgres", settings)
# All physical connections, including retry/metadata helpers, use this label.
connection = connector.get_connection()
```

The optional label is held on each connector, trimmed, converted to printable
ASCII (other characters become `_`), and truncated to 63 bytes. Empty values
fall back to `ddp:source`; a service can pass
`default_application_name="ddp-api:source"` to the factory. Direct PostgreSQL
construction also accepts keyword-only `application_name`. Other engines keep
their existing factory calls and arguments.

Use operation names and opaque internal IDs only, never credentials, SQL or
personal data. Startup tagging requires no cursor/commit and survives rollback.
Canonical retries, search paths and libpq SSL environment settings are retained.
There is no PostgreSQL connection pool in this package. A future pool that shares
physical sessions across jobs needs checkout/reset semantics before these labels
can describe individual jobs. Generic labels do not establish cancellation
ownership.

### Abstract Base Class

Database connectors share the `SqlConnector` interface. Consult each engine's
implementation for supported operations. SFTP implements `FileConnector` and
does not expose SQL methods.

### Database-Specific Implementations

Each connector handles the dialect differences internally — pagination syntax, system catalog queries, type mappings, and connection drivers — so the consuming application doesn't need to care about those details.

---

## Supported Databases

### PostgreSQL

- **Driver:** psycopg2
- **Schema-aware:** Supports `search_path` for multi-schema environments
- **Pagination:** Standard `OFFSET` / `LIMIT`
- **Streaming:** Server-side cursors for memory-efficient large dataset processing
- **Filtering:** JSON-based filter specifications with parameterized queries (prevents SQL injection)
- **Partitioning:** Supports creating partitioned tables with RANGE, LIST, and HASH strategies
- **Query Builder:** Full complex query building from JSON — joins, aggregations, GROUP BY, HAVING, and advanced WHERE conditions

### SQL Server

- **Driver:** pyodbc (ODBC Driver 17)
- **Pagination:** `OFFSET...FETCH NEXT` syntax
- **Streaming:** Cursor-based batch streaming for large tables
- **Schema Extraction:** Queries `sys.indexes`, `sys.columns`, and `sys.foreign_key_columns` for full metadata
- **Type Conversion:** Automatically maps SQL Server types to PostgreSQL equivalents (useful for migrations)
- **Deduplication:** Handles duplicate column names during schema extraction

### IBM Informix

- **Driver:** pyodbc with Informix-specific driver path
- **Pagination:** `SKIP...FIRST` syntax
- **Locale Support:** Configurable CLIENT_LOCALE and DB_LOCALE
- **Encoding:** Uses the configured Latin-1 or UTF-8 locale for text binding and character results, with strict encoding errors
- **Type Mapping:** Translates Informix integer-based column type codes to both TypeScript and PostgreSQL types

### Db2 for IBM i

- **Driver:** `jaydebeapi` with the open-source **JTOpen JDBC driver** (`jt400.jar`) — Db2 for i / Db2/400 on IBM i / AS400. Chosen over the IBM i Access ODBC Driver because `jt400.jar` is freely downloadable (Maven Central / SourceForge) and **not** subject to US export-control gating.
- **Connection:** JDBC URL `jdbc:as400://<host>;libraries=<library>`; the "schema" is an IBM i *library*, and `database` is used as the library when no schema is set. Names are matched in upper case. The optional port is the database host server port (8471, or 9471 with TLS), only needed when the port mapper (449) is not reachable. The `jt400.jar` path is read from the `JT400_JAR` env var (set in the service Dockerfiles).
- **Pagination:** `OFFSET...FETCH FIRST` syntax
- **Catalog Discovery:** Reads table/column/key metadata from the `QSYS2` system catalog views (`SYSTABLES`, `SYSCOLUMNS`, `SYSCST`, `SYSKEYCST`, `SYSINDEXES`, `SYSKEYS`)
- **Type Mapping:** Translates Db2-for-i `DATA_TYPE` names to both TypeScript and PostgreSQL types
- **Values:** `jdbc_types.py` converts JDBC values to exact Python `datetime`, `date`, `Decimal`, `int`, `str` and `bytes`, and binds the same types as query parameters. CCSID 65535 text is decoded, and NUL characters are removed because PostgreSQL text cannot store them.
- **Runtime requirement:** A JVM must be available (the service images already install Java)

---

## Read-only HubSpot source

```python
connector = ConnectorFactory().create_connector("hubspot", {"secret": access_token})
connector.get_connection_tables()  # contacts, companies, deals, tickets
```

- **Access:** a HubSpot access token with the read scope of each object to sync:
  `crm.objects.contacts.read`, `crm.objects.companies.read`, `crm.objects.deals.read`, `tickets`.
- **API version:** `2026-09` (`API_VERSION`). HubSpot supports a dated version for 18 months.
- **Rows:** `hs_object_id` is the primary key. Every active property is a column, including
  hidden and calculated ones. Archived records are not returned.
- **Types:** `number` is NUMERIC, `date` is DATE, `datetime` is TIMESTAMP in UTC, `bool` is BOOLEAN
  and everything else is TEXT. A value that does not match its property type is stored as NULL,
  and a warning reports how many there were for each column.
- **Names:** a property name longer than 63 bytes is shortened with a hash suffix.
- **Failures:** each request is retried on its own for rate limits and outages, so a long stream
  resumes at the failed page. An exhausted daily quota fails immediately.
- **Not supported:** incremental and log replay, partitioning, associations and custom objects.
  `full_sync_only` lets a service reject the first two.

---

## Read-only SFTP file sources

`sftp` is a file-oriented connector, not a database connector. It supports verified-host-key authentication, file/directory listing, metadata retrieval, and incremental binary reads only. It has no SQL/table API and cannot upload, delete, rename, or modify remote files.

Use either a `known_hosts` file or a pinned `SHA256:` host-key fingerprint; omitting both is rejected. Password authentication is supported, as is a private key supplied through `private_key_path` (with optional `private_key_passphrase`). SSH agent, keyboard-interactive, bastion, proxy, and remote-shell support are intentionally not provided.

```python
from ddp_connectors.connectors_factory import ConnectorFactory

connector = ConnectorFactory().create_connector("sftp", {
    "host": "sftp.example.org",
    "port": 22,
    "user": "data-reader",
    "password": "obtained-from-a-secret-store",
    "remote_root": "/exports/data",
    "known_hosts": "/run/secrets/sftp_known_hosts",
    "connect_timeout": 10,
    "auth_timeout": 10,
    "socket_timeout": 30,
})
try:
    for item in connector.list_files(recursive=True):
        if item.is_file:
            with connector.open_file(item.path) as source:
                while chunk := source.read(1024 * 1024):
                    # DeepKube owns the destination object-store upload.
                    consume(chunk)
finally:
    connector.close()
```

The connector is synchronous and must not be shared between threads. Streams are caller-owned; closing the connector invalidates any remaining open streams. Paths are constrained to `remote_root`; symlinks are returned by listing but never traversed or opened.

Configuration: `host`, `user`, and absolute `remote_root` are required; `port` defaults to 22. Configure exactly one authentication field (`password` or `private_key_path`) and exactly one host-trust field (`known_hosts` or `host_key_fingerprint`). Optional timeouts are `connect_timeout`, `auth_timeout`, and `socket_timeout`.

---

## Core Capabilities

### Database error diagnostics

Database `ping()` still returns a boolean. After a failed ping, `last_error`
contains a credential-redacted, readable message and `last_error_details`
contains a JSON-compatible diagnostic record. Both reset at the start of the
next ping. Informix's readable guidance does not replace the original driver
message in the diagnostic record.

The library emits `connector_error {json}` for failed database pings, terminal
owned SQL reads, and existing database exception-log sites. Records include the
operation, connector type and target, original driver text with credentials
redacted, reported SQLSTATE and ODBC operation when available, and traceback
frame locations without source lines or local variables. No SQL statements,
parameters or result rows are added to these records. PostgreSQL's session
debug snapshots log counts rather than session users and row samples.

Known configured credentials, credential assignments and URI authentication are
redacted before logging. Error-formatting failures omit driver details rather
than changing the operation's outcome. Retry budgets, queries and transaction
handling are unchanged. Re-raised driver exceptions retain their original
identity and content; callers remain responsible for sanitizing their own logs
and HTTP responses. This does not configure third-party driver tracing or the
application's global Loguru sinks.

These diagnostics are included in release `0.2.3.1`. Existing pinned consumers
receive them when API and Sync adopt that release. See the
[release record](docs/RELEASE-0.2.3.1.md) for validation and adoption details.

### Data Extraction

- **Batch Pagination** — Fetch rows in configurable page sizes with offset-based pagination, each database using its native syntax
- **Streaming** — Process entire tables through server-side cursors without loading everything into memory, yielding batches as generators
- **Filtered Extraction** — Apply filters at the database level using JSON filter objects that support: equality, comparison (`>`, `<`, `>=`, `<=`), range (`BETWEEN`), set membership (`IN`), string matching (`CONTAINS`, `STARTS_WITH`, `ENDS_WITH`), regex (`MATCHES`), and null checks
- **Delta / CDC** — Fetch only changed rows from log tables since a given timestamp, enabling incremental data synchronization

### Schema Discovery and Conversion

- **Table Discovery** — List all user tables in a database or schema
- **Column Discovery** — Retrieve column names, data types, nullability, default values, and constraint information
- **Full Schema Extraction** — Get complete metadata including ordinal position, primary keys, foreign keys, indexes, and uniqueness
- **Cross-Database Type Mapping** — Convert native types between database systems:
  - SQL Server to PostgreSQL
  - Informix to PostgreSQL
  - Any SQL type to TypeScript (for API/frontend integration)
- **Data-Driven Type Detection** — Infer appropriate PostgreSQL types from pandas Series data samples

### Schema and Table Management

- **Schema Creation** — Create schemas if they don't already exist
- **Table Creation** — Generate and execute CREATE TABLE statements from extracted schemas, with optional index creation
- **Partitioned Tables** — Create partitioned tables with composite primary keys, supporting RANGE partitions by year/month and default partitions
- **Index Management** — Create or drop indexes on specified columns
- **Primary Key Management** — Create or drop primary key constraints
- **Truncation** — Clear all data from a table while preserving its structure

### Query Building (PostgreSQL)

The PostgreSQL connector includes an advanced query builder that constructs SQL from JSON specifications:

- **SELECT** — Fields with optional aggregations (COUNT, SUM, AVG, MIN, MAX, DISTINCT), aliases, and type casting
- **JOIN** — INNER, LEFT, and RIGHT joins with condition specifications
- **WHERE** — Multi-condition filtering with value comparisons, column-to-column comparisons, date extraction, and logical operators
- **GROUP BY** — Grouping with field references
- **HAVING** — Post-aggregation filtering on COUNT, SUM, and other aggregate functions

---

## Connection Settings

Each connector requires a settings dictionary with connection parameters:

| Parameter    | PostgreSQL | SQL Server | Informix | Db2 for i | Description                        |
|-------------|:----------:|:----------:|:--------:|:---------:|-------------------------------------|
| `host`      | Required   | Required   | Required | Required  | DB server hostname/IP (IBM i system name for Db2 for i) |
| `user`      | Required   | Required   | Required | Required  | Authentication username             |
| `password`  | Required   | Required   | Required | Required  | Authentication password             |
| `port`      | Required   | Required   | Required | Required  | Database server port (ignored for Db2-for-i ODBC) |
| `database`  | Required   | Required   | Required | Required  | Target database name (RDB name for Db2 for i) |
| `schema`    | Optional   | -          | -        | Optional  | PostgreSQL schema (search_path) / Db2-for-i library |
| `protocol`  | -          | -          | Required | -         | Informix connection protocol        |
| `locale`    | -          | -          | Required | -         | Informix client and database locale (see below) |

Use connector `type` = `db2i` for Db2 for IBM i.

Informix uses the same `locale` for `CLIENT_LOCALE` and `DB_LOCALE`; it must
match the database. Supported codesets in `language_TERRITORY.codeset` are
`819`/`8859-1` (Latin-1) and `utf8`/`57372` (UTF-8), for example `en_US.819`
or `en_US.utf8`. The driver must support that locale. Unsupported or empty locale
values raise `ValueError` when opening a connection; the factory requires the
`locale` key, as before. Text parameters and character
results use the matching codec via ODBC SQL_CHAR, including NCHAR/NVARCHAR
results requested as narrow text. Unrepresentable strings raise encoding errors;
there is no character replacement or SQL-literal substitution.

Oracle timestamps with precision 0–9 map to `TIMESTAMP`; `WITH TIME ZONE`
and `WITH LOCAL TIME ZONE` map to `TIMESTAMPTZ`. These are base declarations,
so the source precision constraint is not reproduced. PostgreSQL and Python
datetime support at most six fractional digits; Oracle digits beyond that
are not preserved. Mapping a timezone column does not guarantee preservation
of its original zone name or session-dependent local-time semantics.

Existing datamart columns created as `TEXT` remain unchanged after upgrading:
core refresh retains existing table structures. Arrange a separately reviewed
migration or rebuild after checking existing values and timezone assumptions.
See [verification and adoption notes](docs/CONNECTOR-FIXES-20261102.md).

---

## Project Structure

```
ddp_connectors/
    connectors_factory.py              # Factory for creating database connectors
    database_connectors/
        sql_connector.py               # Abstract base class (interface contract)
        postgres_connector.py          # PostgreSQL implementation
        sql_server_connector.py        # SQL Server implementation
        informix_connector.py          # IBM Informix implementation
        db2i_connector.py              # Db2 for IBM i implementation
        sql_connector_utils.py         # Type mapping and conversion utilities
        utils/
            enums.py                   # Query building enumerations
            postgres_connector_utils.py # PostgreSQL query builder utilities
```

---

## Dependencies

| Package      | Purpose                                      |
|-------------|----------------------------------------------|
| `pyodbc`    | SQL Server and Informix connections           |
| `psycopg2-binary` | PostgreSQL connections (the `psycopg2` import) |
| `jaydebeapi` | Db2 for IBM i connections (JDBC via JTOpen)  |
| `JPype1`    | JVM bridge used by `jaydebeapi`               |
| `sqlalchemy` | SQL type mapping and handling                |
| `oracledb` | Oracle database connections |
| `loguru`     | Structured logging                           |
| `mysql-connector-python` | MySQL connections |
| `pymongo<4` | MongoDB, compatible with current consumers' driver pins |
| `pandas`, `numpy<2` | Type inference and batch data conversion |
| `paramiko` | Read-only SFTP |

> Db2 for IBM i also needs `jt400.jar` (the JTOpen driver) on disk and a JVM available. The service Dockerfiles set `JT400_JAR` to its vendored location under `app/main/drivers/`.

---

## Compatibility and release checks

PostgreSQL ordinary and partitioned table builders accept the keyword-only
`include_defaults=True` option. It copies validated literals (including common
built-in PostgreSQL casts); functions, custom casts and source-dialect SQL are
omitted. Calls without the option preserve the existing default-free SQL.
Partitioned parents receive exactly one primary key from their explicit key and
partition column. Exact identifier spelling, including embedded quotes, is retained.

```sh
python -m pip install build twine
python scripts/smoke_install.py
python scripts/smoke_install.py --constraints tests/consumer-constraints.txt
```

The package builds and installs independently of ddp-lib. Oracle's
`serialize_if_needed` lives in `database_connectors/sql_connector_utils.py`
and preserves the existing JSON encoding and scalar return behavior.

Each command builds release artifacts, installs wheel and sdist separately into
fresh environments, runs `pip check` and all contract/import tests, and verifies
that ddp-lib is absent. The constraint profile matches Python 3.10
consumers. See [audit](docs/KAN-5.md), [changes](CHANGELOG.md) and
[release procedure](RELEASING.md).

---

## Requirements

- Python >= 3.10 (matching canonical syntax and existing consumer images)
- Appropriate database drivers installed on the host system (ODBC Driver 17 for SQL Server, Informix ODBC driver for Informix)

---

## License

MIT
