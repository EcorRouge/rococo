"""Tests for transaction handling in the SQL adapters' run_transaction method."""
from unittest.mock import MagicMock

import pytest

from rococo.data import MySqlAdapter, PostgreSQLAdapter


@pytest.fixture(params=[MySqlAdapter, PostgreSQLAdapter])
def adapter(request):
    """An adapter whose connection is shared and stays open between uses."""
    connection = MagicMock()
    return request.param(
        'host', 1234, 'user', 'password', 'database',
        connection_resolver=lambda **_: connection,
        connection_closer=lambda _: None,
    )


def test_run_transaction_commits_on_success(adapter):
    with adapter:
        adapter.run_transaction([('INSERT 1', ('a',)), 'INSERT 2'])

        assert adapter._cursor.execute.call_count == 2
        adapter._connection.commit.assert_called_once_with()
        adapter._connection.rollback.assert_not_called()


def test_run_transaction_rolls_back_when_a_query_fails(adapter):
    error = RuntimeError('second query failed')
    with adapter:
        adapter._cursor.execute.side_effect = [None, error]

        with pytest.raises(RuntimeError) as exc_info:
            adapter.run_transaction(['INSERT 1', 'INSERT 2'])

        assert exc_info.value is error
        adapter._connection.rollback.assert_called_once_with()
        adapter._connection.commit.assert_not_called()


def test_run_transaction_rolls_back_when_commit_fails(adapter):
    error = RuntimeError('commit failed')
    with adapter:
        adapter._connection.commit.side_effect = error

        with pytest.raises(RuntimeError) as exc_info:
            adapter.run_transaction(['INSERT 1'])

        assert exc_info.value is error
        adapter._connection.rollback.assert_called_once_with()


def test_run_transaction_raises_original_error_when_rollback_fails(adapter):
    error = RuntimeError('connection lost')
    with adapter:
        adapter._cursor.execute.side_effect = error
        adapter._connection.rollback.side_effect = RuntimeError('rollback failed')

        with pytest.raises(RuntimeError) as exc_info:
            adapter.run_transaction(['INSERT 1'])

        assert exc_info.value is error
