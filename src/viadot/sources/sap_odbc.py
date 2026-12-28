"""SAP ODBC source class."""

import logging
import time
from typing import Literal

import pandas as pd
from pydantic import BaseModel, SecretStr
import pyodbc

from viadot.config import get_source_credentials
from viadot.sources.base import Record, Source
from viadot.utils import add_viadot_metadata_columns


logger = logging.getLogger(__name__)

class SAPODBCCredentials(BaseModel):
    """SAP ODBC credentials.

    Uses simple authentication:
        - username: The user name to use for the connection.
        - password: The password to use for the connection.
        - host: The ip address to use for the connection.
        - port: The port to use for the connection.
        - database: The database name to use for the connection.
        - driver: The drivar name. Defaults to HDBODBC.
        - ssl_certificate: Whether to validate the SSL certificate. Defaults to True.
        - encrypt: Whether to encrypt the connection. Defaults to True.
    """

    username: str | None = None
    password: SecretStr | None = None
    host: str
    port: str
    database: str | None = None
    driver: str = "HDBODBC"
    ssl_certificate: bool | None = None
    encrypt: bool | None = None


class SAPODBC(Source):
    """Quering the SAP via ODBC source using pyodbc library."""
    DEFAULT_SCHEMA = "dbo"

    def __init__(
        self,
        credentials: SAPODBCCredentials | None = None,
        config_key: str | None = None,
        *args,
        **kwargs,
    ):
        """Connector for SAP HANA ODBC.

        Args:
            credentials (SAPODBCCredentials | None, optional): The credentials to use.
                Defaults to None.
            config_key (str | None, optional): The viadot config key from which to read
                the credentials. Defaults to None.
        """
        raw_creds = credentials or get_source_credentials(config_key) or {}

        if isinstance(raw_creds, SAPODBCCredentials):
            validated_creds = raw_creds.dict(by_alias=True)
        else:
            validated_creds = SAPODBCCredentials(**raw_creds).dict(
                by_alias=True
            )  # validate the credentials

        super().__init__(*args, credentials=validated_creds, **kwargs)

        self._con = None

    @property
    def connection_string(self) -> str:
        """Generate a connection string from params or config.

        Note that the user and password are escaped with '{}' characters.

        Returns:
            str: The ODBC connection string.
        """
        self.host = self.credentials.get("host")
        self.port = self.credentials.get("port")
        self.username = self.credentials.get("username")
        self.driver = self.credentials.get("driver")
        self.database = self.credentials.get("database")
        self.ssl_certificate = self.credentials.get("ssl_certificate")
        self.encrypt = self.credentials.get("encrypt")
        self.password = self.credentials.get("password")

        conn_str = f"DRIVER={{{self.driver}}};serverNode={self.host}:{self.port};"

        if self.database:
            conn_str += f"databaseName={self.database};"
        if self.username:
            conn_str += f"UID={self.username};"
        if self.password:
            conn_str += f"PWD={self.password.get_secret_value()};"

        if self.ssl_certificate is not None:
            conn_str += f"sslValidateCertificate={str(self.ssl_certificate).lower()};"
        if self.encrypt is not None:
            conn_str += f"encrypt={str(self.encrypt).lower()};"

        return conn_str

    @property
    def connection(self) -> pyodbc.Connection:
        """Create or return an existing ODBC connection.

        Returns:
            Connection: The ODBC connection.
        """
        if self._con is None:
            self._con = pyodbc.connect(self.connection_string)
        return self._con

    def run(self, query: str) -> tuple[list[Record] | bool, list[str] | None]:
        """Execute a query and return the result.

        Args:
            query (str): The query to execute.

        Returns:
            tuple: query result and column names (if available).
        """
        logger.debug("Obtaining database connection...")
        connection = self.connection

        logger.debug("Executing query")
        cursor = connection.cursor()
        start_time = time.perf_counter()

        try:
            cursor.execute(query)

            columns = (
                [column[0] for column in cursor.description]
                if cursor.description is not None
                else None
            )

            result = cursor.fetchall() if columns is not None else True
            execution_time = time.perf_counter() - start_time

            if columns is not None:
                logger.info(
                    "Fetched %s rows in %.2f seconds.",
                    len(result),
                    execution_time,
                )
            else:
                logger.debug(
                    "Query executed successfully in %.2f seconds. " \
                    "No result set returned.",
                    execution_time,
                )

        finally:
            cursor.close()
            logger.debug("Database cursor closed.")

        return result, columns

    @property
    def schemas(self) -> list[str]:
        """Return a list of all schemas."""
        schemas_tuples = self.run("select schema_name from sys.schemas")[0]
        return [schema_tuple[0] for schema_tuple in schemas_tuples]

    @property
    def tables(self) -> list[str]:
        """Return a list of all tables in the database."""
        tables_tuples = self.run("select schema_name, table_name from sys.tables")[0]

        return [".".join(row) for row in tables_tuples]

    def exists(self, table: str, schema: str | None = None) -> bool:
        """Check whether a table exists.

        Args:
            table (str): The table to be checked.
            schema (str, optional): The schema where the table is located.
                Defaults to 'dbo'.

        Returns:
            bool: Whether the table exists.
        """
        if not schema:
            schema = self.DEFAULT_SCHEMA

        list_table_info_query = f"""
            SELECT *
            FROM sys.tables t
            JOIN sys.schemas s
                ON t.schema_id = s.schema_id
            WHERE s.name = '{schema}' AND t.name = '{table}'
        """  # noqa: S608
        return bool(self.run(list_table_info_query)[0])

    @add_viadot_metadata_columns
    def to_df(
        self,
        query: str,
        if_empty: Literal["warn", "skip", "fail"] = "warn",
    ) -> pd.DataFrame:
        """Execute a query and return the result as a pandas DataFrame.

        Args:
            query (str): The query to execute.
            connection (pyodbc.Connection, optional): The connection to use to pull
            the data.
            if_empty (Literal["warn", "skip", "fail"], optional): What to do if the
                query returns no data. Defaults to None.

        Returns:
            pd.DataFrame: The resulting data as a pandas DataFrame.
        """
        rows, columns = self.run(query)

        if columns is not None:
            df = pd.DataFrame.from_records(rows, columns=columns)
            if df.empty:
                self._handle_if_empty(if_empty=if_empty)
        else:
            df = pd.DataFrame()

        logger.info(
            f"Successfully downloaded {df.shape[0]} rows and {df.shape[1]} columns of data to a DataFrame."
        )
        return df
