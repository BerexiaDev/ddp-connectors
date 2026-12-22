from ddp_connectors.retry import RetryPolicy
from ddp_connectors.connection_labels import normalize_application_name


class ConnectorFactory():
    """Create canonical connectors with an optional PostgreSQL session label."""
    
    def __init__(self, application_name="ddp:source", *, default_application_name="ddp:source"):
        self.application_name = normalize_application_name(application_name, default_application_name)
    
    def create_connector(self, connector_type, connector_settings):
        connector = self._create_connector(connector_type, connector_settings)
        if isinstance(connector, RetryPolicy):
            for setting in ("max_connection_retries", "retry_backoff_seconds"):
                if setting in connector_settings:
                    setattr(connector, setting, connector_settings[setting])
            connector._read_attempts()  # Validate retry settings before doing any IO.
        return connector

    def _create_connector(self, connector_type, connector_settings):

        if connector_type == 'sftp':
            from ddp_connectors.file_connectors.sftp_connector import SftpConnector
            return SftpConnector.from_settings(connector_settings)

        if connector_type == 'hubspot':
            from ddp_connectors.api_connectors.hubspot_connector import HubspotConnector
            return HubspotConnector(connector_settings.get("secret"))

        if connector_type == 'sqlserver':
            from ddp_connectors.database_connectors.sql_server_connector import SqlServerConnector
            connector = SqlServerConnector(connector_settings["host"], connector_settings["user"],
                                           connector_settings["password"],connector_settings["port"],
                                           connector_settings["database"])
            return connector

        elif connector_type == 'postgres':
            from ddp_connectors.database_connectors.postgres_connector import PostgresConnector
            connector = PostgresConnector(connector_settings["host"], connector_settings["user"],
                                          connector_settings["password"], connector_settings["port"],
                                          connector_settings["database"], connector_settings.get("schema", 'public'),
                                          application_name=self.application_name)
            return connector

        elif connector_type == 'informix':
            from ddp_connectors.database_connectors.informix_connector import InformixConnector
            connector = InformixConnector(connector_settings["host"], connector_settings["user"],
                                          connector_settings["password"], connector_settings["port"],
                                          connector_settings["database"], connector_settings["protocol"], connector_settings["locale"])
            return connector
        
        
        elif connector_type == 'oracle':
            from ddp_connectors.database_connectors.oracle_connector import OracleConnector
            connector = OracleConnector(connector_settings["host"], connector_settings["user"],
                                          connector_settings["password"], connector_settings["port"],
                                          connector_settings["database"], connector_settings.get("schema"))
            return connector

    
        elif connector_type == 'mongo':
            from ddp_connectors.database_connectors.mongo_connector import MongoConnector
            connector = MongoConnector(connector_settings["host"], connector_settings["user"],
                                          connector_settings["password"], connector_settings["port"],
                                          connector_settings["database"])
            return connector
        elif connector_type == 'mysql':
            from ddp_connectors.database_connectors.mysql_connector import MySQLConnector
            connector = MySQLConnector(connector_settings["host"], connector_settings["user"],
                                       connector_settings["password"], connector_settings["port"],
                                       connector_settings["database"])
            return connector

        elif connector_type == 'db2i':
            from ddp_connectors.database_connectors.db2i_connector import Db2iConnector
            connector = Db2iConnector(connector_settings["host"], connector_settings["user"],
                                      connector_settings["password"], connector_settings["port"],
                                      connector_settings["database"], connector_settings.get("schema"))
            return connector

        raise ValueError("Unsupported connector type: {}".format(connector_type))

    
