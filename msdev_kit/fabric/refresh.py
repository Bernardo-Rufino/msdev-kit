"""Shared Power BI refresh conflict policies."""

import time
from typing import Callable, Dict, List, Literal, Optional

AlreadyRunningPolicy = Literal['fail', 'wait', 'reuse', 'restart']

_TERMINAL = {'completed', 'success', 'succeeded', 'failed', 'cancelled', 'canceled', 'disabled'}
_SUCCESS = {'completed', 'success', 'succeeded'}


def _status(entry: Dict) -> str:
    return str(entry.get('status', '')).strip().lower()


def _active(entry: Dict) -> bool:
    if _status(entry) in _TERMINAL:
        return False
    if entry.get('endTime'):
        return False
    return True


def resolve_refresh_conflict(
    history: Callable[[], List[Dict]],
    cancel: Callable[[str], Dict],
    *,
    id_key: str,
    policy: AlreadyRunningPolicy,
    timeout_seconds: float = 3600,
    polling_interval_seconds: float = 30,
) -> Optional[Dict]:
    """Resolve a pre-existing refresh; return its result only for successful reuse.

    The caller must serialize operations per artifact across processes. This
    function does not retry refresh submissions or claim ownership of a job.
    Timeout bounds polling, not the duration of an in-flight HTTP request.
    """
    if policy not in ('fail', 'wait', 'reuse', 'restart'):
        raise ValueError('Unsupported already-running policy')
    if timeout_seconds <= 0 or polling_interval_seconds <= 0:
        raise ValueError('Timeout and polling interval must be positive')
    deadline = time.monotonic() + timeout_seconds
    running = [entry for entry in history() if _active(entry)]
    if not running:
        return None
    if len(running) != 1 or not running[0].get(id_key):
        raise RuntimeError('Cannot uniquely identify the active refresh')
    refresh_id = running[0][id_key]
    if policy == 'fail':
        raise RuntimeError('A refresh is already running')
    if policy == 'restart':
        cancel(refresh_id)
    while True:
        matches = [entry for entry in history() if entry.get(id_key) == refresh_id]
        if len(matches) != 1:
            raise RuntimeError('Existing refresh could not be uniquely tracked')
        entry = matches[0]
        if not _active(entry):
            if _status(entry) not in _TERMINAL:
                raise RuntimeError('Existing refresh ended with an unknown status')
            if policy == 'reuse':
                if _status(entry) not in _SUCCESS:
                    raise RuntimeError('Existing refresh did not succeed')
                return {'message': 'Reused', 'request_id': refresh_id, 'content': entry}
            if any(_active(item) for item in history()):
                raise RuntimeError('Another refresh started while resolving the conflict')
            return None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('Timed out waiting for the existing refresh')
        time.sleep(min(polling_interval_seconds, remaining))
