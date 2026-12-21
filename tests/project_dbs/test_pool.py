"""The project DB and the Add store share one checkout limit, including nested calls."""

import threading
import time

from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import pytest

from memos.configs.project_db import PostgresProjectDBConfig
from memos.project_dbs.exceptions import ProjectDBError
from memos.project_dbs.pool import ProjectPool, pool_operation
from memos.utils import timed_stage


@pytest.fixture
def events(monkeypatch):
    records = []
    monkeypatch.setattr(
        timed_stage,
        "emit_now",
        lambda biz, stage, **fields: records.append((biz, stage, fields)),
    )
    return records


@pytest.fixture
def pool(events, monkeypatch):
    monkeypatch.setattr("memos.project_dbs.pool._STATS_SECONDS", 0.01)
    config = PostgresProjectDBConfig(
        host="localhost",
        db_name="test",
        user="test",
        password="",
        maxconn=2,
        connection_wait_timeout=0,
    )
    driver = Mock()
    driver.getconn.side_effect = object
    pool = ProjectPool(config, lambda **kwargs: driver)
    yield pool
    pool.closeall()


def test_one_sample_per_loan_with_both_timings(pool, events, monkeypatch):
    monkeypatch.setattr("memos.project_dbs.pool.perf_counter", Mock(side_effect=[1, 1.125, 1.375]))
    with pool_operation("add_claim", "extract"):
        conn = pool.getconn()
    assert pool.stats() == {"pool_in_use": 1, "pool_waiters": 0}
    pool.putconn(conn)
    assert pool.stats() == {"pool_in_use": 0, "pool_waiters": 0}
    (sample,) = [
        fields for biz, stage, fields in events if (biz, stage) == ("project_db", "connection")
    ]
    assert sample["pool_acquire_ms"] == 125
    assert sample["connection_hold_ms"] == 250
    assert (sample["op"], sample["job_stage"], sample["result"]) == (
        "add_claim",
        "extract",
        "success",
    )
    assert sample["pid"] and sample["pod"]


def test_separate_transactions_allowed_but_never_wait_for_own_slot(pool, events):
    first, second = pool.getconn(), pool.getconn()
    assert first is not second
    with pytest.raises(ProjectDBError, match="nested"):
        pool.getconn()
    assert pool.stats() == {"pool_in_use": 2, "pool_waiters": 0}
    pool.putconn(second)
    pool.putconn(first)
    assert any(f.get("result") == "error" and "connection_hold_ms" not in f for _, _, f in events)


def test_waiter_wakes_up_and_no_permit_leaks(pool):
    first, second = pool.getconn(), pool.getconn()
    with ThreadPoolExecutor(max_workers=1) as workers:
        waiting = workers.submit(pool.getconn)
        try:
            deadline = time.monotonic() + 2
            while not pool.stats()["pool_waiters"] and time.monotonic() < deadline:
                time.sleep(0.001)
            assert pool.stats() == {"pool_in_use": 2, "pool_waiters": 1}
            assert pool.pool.getconn.call_count == 2
        finally:
            pool.putconn(first)
        pool.putconn(waiting.result(timeout=2))
    pool.putconn(second)
    assert pool.stats() == {"pool_in_use": 0, "pool_waiters": 0}


def test_driver_errors_and_double_return_do_not_leak_or_inflate_slots(pool, events):
    pool.pool.getconn.side_effect = ValueError("private")
    with pytest.raises(ValueError):
        pool.getconn()
    pool.pool.getconn.side_effect = object
    conn = pool.getconn()
    pool.pool.putconn.side_effect = ValueError("private")
    with pytest.raises(ValueError):
        pool.putconn(conn)
    with pytest.raises(ProjectDBError):
        pool.putconn(conn)
    pool.pool.putconn.side_effect = None
    first, second = pool.getconn(), pool.getconn()
    pool.putconn(second)
    pool.putconn(first)
    assert pool.stats() == {"pool_in_use": 0, "pool_waiters": 0}
    assert "private" not in str(events)
    assert len([f for _, _, f in events if f.get("result") == "error"]) == 2


def test_concurrent_nested_borrowers_do_not_deadlock(pool):
    ready = threading.Barrier(2, timeout=2)
    finished = threading.Barrier(2, timeout=2)

    def nested():
        outer = pool.getconn()
        try:
            ready.wait()
            with pytest.raises(ProjectDBError, match="nested"):
                pool.getconn()
            finished.wait()
        finally:
            pool.putconn(outer)

    pool.config.connection_wait_timeout = 1
    with ThreadPoolExecutor(max_workers=2) as workers:
        tasks = [workers.submit(nested) for _ in range(2)]
        for task in tasks:
            task.result(timeout=3)
    assert pool.stats() == {"pool_in_use": 0, "pool_waiters": 0}


def test_configured_wait_timeout_applies_to_add(pool, events):
    pool.config.connection_wait_timeout = 1
    first, second = pool.getconn(), pool.getconn()
    with ThreadPoolExecutor(max_workers=1) as workers:
        try:
            with pytest.raises(RuntimeError, match="busy"):
                workers.submit(pool.getconn).result(timeout=3)
        finally:
            pool.putconn(first)
            pool.putconn(second)
    (failure,) = [f for _, _, f in events if f.get("result") == "timeout"]
    assert failure["pool_acquire_ms"] >= 950
    assert "connection_hold_ms" not in failure
    assert pool.stats() == {"pool_in_use": 0, "pool_waiters": 0}


def test_reports_idle_and_busy_and_stops_on_close(pool, events):
    def wait_for_count(count):
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if any(
                stage == "pool_status" and f["pool_in_use"] == count and f["pool_waiters"] == 0
                for _, stage, f in events
            ):
                return
            time.sleep(0.005)
        pytest.fail(f"missing status for {count} loans")

    wait_for_count(0)
    conn = pool.getconn()
    wait_for_count(1)
    pool.putconn(conn)
    pool.closeall()
    pool._reporter.join(timeout=2)
    assert not pool._reporter.is_alive()


def test_close_wakes_waiters_even_with_no_timeout(pool):
    first, second = pool.getconn(), pool.getconn()
    with ThreadPoolExecutor(max_workers=1) as workers:
        waiting = workers.submit(pool.getconn)
        try:
            deadline = time.monotonic() + 2
            while not pool.stats()["pool_waiters"] and time.monotonic() < deadline:
                time.sleep(0.001)
            assert pool.stats()["pool_waiters"] == 1
            pool.closeall()
            with pytest.raises(ProjectDBError, match="closed"):
                waiting.result(timeout=1)
        finally:
            if not waiting.done():
                pool.putconn(first)
                pool.putconn(second)
    assert pool.stats() == {"pool_in_use": 0, "pool_waiters": 0}
    with pytest.raises(ProjectDBError, match="closed"):
        pool.getconn()


def test_logging_failure_never_loses_a_slot_or_masks_return(pool, monkeypatch):
    monkeypatch.setattr(timed_stage, "emit_now", Mock(side_effect=OSError))
    for _ in range(3):
        pool.putconn(pool.getconn())
    assert pool.stats() == {"pool_in_use": 0, "pool_waiters": 0}
