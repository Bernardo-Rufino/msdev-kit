"""Mocked tests for shared refresh conflict handling."""
from unittest.mock import Mock

import pytest

from msdev_kit.fabric.refresh import resolve_refresh_conflict


def active():
    return [{'requestId': 'job', 'status': 'Unknown'}]


def terminal(status='Completed'):
    return [{'requestId': 'job', 'status': status, 'endTime': '2026-01-01T00:00:00Z'}]


@pytest.mark.parametrize('policy', ['fail', 'wait', 'reuse', 'restart'])
def test_no_active_refresh(policy):
    cancel = Mock()
    assert resolve_refresh_conflict(
        lambda: terminal(), cancel, id_key='requestId', policy=policy
    ) is None
    cancel.assert_not_called()


def test_fail_does_not_cancel():
    cancel = Mock()
    with pytest.raises(RuntimeError, match='already running'):
        resolve_refresh_conflict(active, cancel, id_key='requestId', policy='fail')
    cancel.assert_not_called()


@pytest.mark.parametrize('policy,status', [('wait', 'Completed'), ('restart', 'Cancelled')])
def test_wait_or_restart(policy, status):
    history = Mock(side_effect=[active(), terminal(status), terminal(status)])
    cancel = Mock()
    assert resolve_refresh_conflict(
        history, cancel, id_key='requestId', policy=policy
    ) is None
    if policy == 'restart':
        cancel.assert_called_once_with('job')
    else:
        cancel.assert_not_called()


def test_reuse_returns_existing_success():
    history = Mock(side_effect=[active(), terminal()])
    cancel = Mock()
    result = resolve_refresh_conflict(history, cancel, id_key='requestId', policy='reuse')
    assert result['message'] == 'Reused'
    assert result['request_id'] == 'job'
    cancel.assert_not_called()


def test_reuse_failure_is_not_success():
    history = Mock(side_effect=[active(), terminal('Failed')])
    with pytest.raises(RuntimeError, match='did not succeed'):
        resolve_refresh_conflict(history, Mock(), id_key='requestId', policy='reuse')


def test_ambiguous_active_refresh_fails_closed():
    cancel = Mock()
    with pytest.raises(RuntimeError, match='uniquely identify'):
        resolve_refresh_conflict(
            lambda: active() + [{'requestId': 'other', 'status': 'Unknown'}],
            cancel, id_key='requestId', policy='restart',
        )
    cancel.assert_not_called()


def test_disappearing_job_fails_closed():
    history = Mock(side_effect=[active(), []])
    with pytest.raises(RuntimeError, match='uniquely tracked'):
        resolve_refresh_conflict(history, Mock(), id_key='requestId', policy='wait')


def test_cancellation_error_prevents_restart():
    cancel = Mock(side_effect=RuntimeError('Cancellation failed'))
    with pytest.raises(RuntimeError, match='Cancellation failed'):
        resolve_refresh_conflict(active, cancel, id_key='requestId', policy='restart')
