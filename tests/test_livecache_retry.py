"""A failed Sheets read must be retried quickly, even when nobody is using the app.

Before this, an idle app waited about 10 minutes to retry the schedule tab, so one
slow reply from Google paged the operator.

Run:  python tests/test_livecache_retry.py   (or pytest)
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import livecache as lc  # noqa: E402


def _store(loader, ttl=120):
    s = lc.Store("t", ttl, 3600)   # not registered, so the keepalive thread leaves it alone
    s.loader = loader
    return s


def _failing():
    raise TimeoutError("Read timed out")


def test_failed_read_is_retried_within_seconds_when_idle():
    s = _store(lambda: "good")
    s.value, s.loaded_at = "old", time.time() - 10_000
    s.loader = _failing
    s._refresh_job()
    now = s.failed_at
    assert not lc.due_for_refresh(s, now + 5, active=False)
    assert lc.due_for_refresh(s, now + lc.RETRY_FIRST_SECONDS, active=False)
    assert s.value == "old"                       # the last good copy is still served


def test_success_clears_the_error_and_returns_to_normal_pace():
    s = _store(_failing)
    s.value, s.loaded_at = "old", time.time() - 10_000
    s._refresh_job()
    s.loader = lambda: "new"
    s._refresh_job()
    assert s.value == "new" and s.last_error == "" and s.fails == 0
    assert not lc.due_for_refresh(s, time.time() + 60, active=False)


def test_three_retries_fit_before_the_three_minute_alert():
    s = _store(_failing)
    s.value, s.loaded_at = "old", time.time() - 10_000
    elapsed, waits = 0, []
    for _ in range(3):
        s._refresh_job()
        wait = next(w for w in range(1, 600) if lc.due_for_refresh(s, s.failed_at + w, active=False))
        waits.append(wait)
        elapsed += wait
    assert waits == [20, 40, 80] and elapsed < 180


def test_long_outage_does_not_hammer_google():
    s = _store(_failing)
    for _ in range(12):
        s._refresh_job()
    assert not lc.due_for_refresh(s, s.failed_at + lc.RETRY_MAX_SECONDS - 1, active=True)
    assert lc.due_for_refresh(s, s.failed_at + lc.RETRY_MAX_SECONDS, active=True)


def test_first_load_failure_is_retried_too():
    s = _store(_failing)
    assert s.get(default="fallback") == "fallback"
    assert s.value is None and lc.due_for_refresh(s, s.failed_at + lc.RETRY_FIRST_SECONDS, active=False)


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in fns:
        fn()
        print("ok", fn.__name__)
    print(f"{len(fns)} passed")
