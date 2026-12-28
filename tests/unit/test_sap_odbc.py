from unittest.mock import Mock

import pandas as pd
import pytest

from viadot.sources.sap_odbc import SAPODBC, SAPODBCCredentials


@pytest.fixture
def credentials():
    return SAPODBCCredentials(
        username="user",
        password="xyz",  # noqa: S106
        host="sap",
        port="123",
        database="database",
    )


@pytest.fixture
def mock_cursor():
    cursor = Mock()
    cursor.description = [
        ("ID", ),
        ("NAME",),
    ]
    cursor.fetchall.return_value = [
        (1, "x"),
        (2, "y"),
    ]
    return cursor


@pytest.fixture
def mock_connection(mock_cursor):
    connection = Mock()
    connection.cursor.return_value = mock_cursor
    return connection


@pytest.fixture
def source(credentials, mock_connection):
    source = SAPODBC.__new__(SAPODBC)
    source.credentials = credentials.model_dump()
    source._con = mock_connection
    return source



def test_credentials_default():
    creds = SAPODBCCredentials(
        username="user",
        host="sap",
        port="123",
    )

    assert creds.driver == "HDBODBC"
    assert creds.database is None
    assert creds.ssl_certificate is None


def test_credentials_required():
    with pytest.raises(ValueError, match="host"):
        SAPODBCCredentials(
            username="user",
            password="xyz",  # noqa: S106
        )


def test_init_with_given_credentials(credentials, monkeypatch):
    monkeypatch.setattr(
        "viadot.sources.sap_odbc.pyodbc.connect",
        Mock(),
    )

    source = SAPODBC(credentials=credentials)

    assert source.credentials["username"] == "user"
    assert source.credentials["port"] == "123"


def test_connection_string(source):
    conn_str = source.connection_string

    assert (
        conn_str
        == "DRIVER={HDBODBC};serverNode=sap:123;databaseName=database;UID=user;PWD=xyz;"
    )


def test_connection_string_with_ssl_disabled():
    credentials = SAPODBCCredentials(
        username="user",
        host="sap",
        port="123",
        database="database",
        ssl_certificate=False,
    )

    source = SAPODBC.__new__(SAPODBC)
    source.credentials = credentials.model_dump()

    conn_str = source.connection_string

    assert (
        conn_str
        == "DRIVER={HDBODBC};serverNode=sap:123;databaseName=database;UID=user;sslValidateCertificate=false;"
    )


def test_connection(source, monkeypatch):
    mock_conn = Mock()

    connect = Mock(return_value=mock_conn)

    monkeypatch.setattr(
        "viadot.sources.sap_odbc.pyodbc.connect",
        connect,
    )

    source._con = None

    connection = source.connection

    assert connection is mock_conn
    connect.assert_called_once_with(source.connection_string)


def test_run_select_query(source, mock_connection, mock_cursor):
    result, columns = source.run("SELECT * FROM test_table")

    assert result == [
        (1, "x"),
        (2, "y"),
    ]
    assert columns == ["ID", "NAME"]

    mock_connection.cursor.assert_called_once()
    mock_cursor.execute.assert_called_once_with("SELECT * FROM test_table")
    mock_cursor.fetchall.assert_called_once()
    mock_cursor.close.assert_called_once()


def test_schemas(source, monkeypatch):
    run = Mock(
        return_value=(
            [
                ("SYS",),
                ("DBO",),
            ],
            ["SCHEMA_NAME"],
        )
    )

    monkeypatch.setattr(source, "run", run)

    assert source.schemas == ["SYS", "DBO"]

    run.assert_called_once_with("select schema_name from sys.schemas")


def test_tables(source, monkeypatch):
    run = Mock(
        return_value=(
            [
                ("DBO", "CUSTOMERS"),
                ("DBO", "ORDERS"),
            ],
            ["SCHEMA_NAME", "TABLE_NAME"],
        )
    )

    monkeypatch.setattr(source, "run", run)

    assert source.tables == ["DBO.CUSTOMERS", "DBO.ORDERS"]


def test_exists_returns_true(source, monkeypatch):
    run = Mock(
        return_value=(
            [("CUSTOMERS",)],
            ["TABLE_NAME"],
        )
    )

    monkeypatch.setattr(source, "run", run)

    result = source.exists(schema="DBO", table="CUSTOMERS")

    assert result is True


def test_to_df_select_query(source, mock_cursor):
    df = source.to_df(query="SELECT * FROM test_table")

    assert isinstance(df, pd.DataFrame)
    assert df.shape == (2, 4)
    assert df["ID"].tolist() == [1, 2]
    assert df["NAME"].tolist() == ["x", "y"]

    mock_cursor.execute.assert_called_once_with("SELECT * FROM test_table")
    mock_cursor.fetchall.assert_called_once()
    mock_cursor.close.assert_called_once()
