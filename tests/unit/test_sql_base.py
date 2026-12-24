"""Unit tests for the base SQL source."""

from unittest.mock import MagicMock

import pytest

from viadot.sources.base import SQL


def make_sql(description, rows=None):
    """Create an SQL source backed by a mock connection and cursor."""
    sql = SQL()
    cursor = MagicMock()
    cursor.description = description
    cursor.fetchall.return_value = rows or []
    con = MagicMock()
    con.cursor.return_value = cursor
    sql._con = con
    return sql, cursor, con


@pytest.mark.parametrize(
    "query",
    [
        "WITH base AS (SELECT 1 AS x) INSERT INTO t SELECT * FROM base",
        "WITH base AS (SELECT 1 AS x) UPDATE t SET x = 1",
        "WITH base AS (SELECT 1 AS x) DELETE FROM t",
    ],
)
def test_run_with_cte_dml_does_not_fetch(query):
    """WITH...INSERT/UPDATE/DELETE has no result set, so run() must not fetch."""
    sql, cursor, con = make_sql(description=None)
    cursor.fetchall.side_effect = Exception(
        "No results. Previous SQL was not a query."
    )

    assert sql.run(query) is True
    cursor.fetchall.assert_not_called()
    con.commit.assert_called_once_with()


def test_run_select_returns_rows():
    """A plain SELECT still returns the fetched rows."""
    sql, cursor, con = make_sql(description=[("x",)], rows=[(1,), (2,)])

    assert sql.run("SELECT x FROM t") == [(1,), (2,)]
    cursor.fetchall.assert_called_once_with()
    con.commit.assert_called_once_with()


def test_run_with_select_returns_rows():
    """A WITH...SELECT still returns the fetched rows."""
    sql, cursor, con = make_sql(description=[("x",)], rows=[(1,)])

    assert sql.run("WITH base AS (SELECT 1 AS x) SELECT * FROM base") == [(1,)]
    cursor.fetchall.assert_called_once_with()
    con.commit.assert_called_once_with()


def test_run_empty_select_returns_empty_list():
    """An empty SELECT result set is still fetched and returns []."""
    sql, cursor, con = make_sql(description=[("x",)], rows=[])

    assert sql.run("SELECT x FROM t WHERE 1 = 0") == []
    cursor.fetchall.assert_called_once_with()
    con.commit.assert_called_once_with()


def test_run_plain_insert_does_not_fetch():
    """A plain INSERT keeps returning True without fetching."""
    sql, cursor, con = make_sql(description=None)

    assert sql.run("INSERT INTO t VALUES (1)") is True
    cursor.fetchall.assert_not_called()
    con.commit.assert_called_once_with()
