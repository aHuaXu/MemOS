"""Connection limits shared by project memory reads and writes."""

from unittest.mock import Mock

import pytest

from memos.project_dbs.pool import ProjectPool


def test_timeout_does_not_reach_driver_or_lose_capacity():
    driver = Mock(maxconn=1)
    pool = ProjectPool(driver, wait_timeout=1)
    conn = pool.getconn()
    with pytest.raises(RuntimeError, match="Project DB connection pool busy"):
        pool.getconn()
    driver.getconn.assert_called_once_with()
    pool.putconn(conn)
    pool.putconn(pool.getconn())
    assert driver.getconn.call_count == 2


def test_zero_timeout_waits_indefinitely():
    pool = ProjectPool(Mock(maxconn=1), wait_timeout=0)
    pool._slots = Mock()
    pool.putconn(pool.getconn())
    pool._slots.acquire.assert_called_once_with(timeout=None)
    pool._slots.release.assert_called_once_with()


@pytest.mark.parametrize("method", ["getconn", "putconn"])
def test_driver_error_releases_the_slot(method):
    driver = Mock(maxconn=1)
    pool = ProjectPool(driver, wait_timeout=1)
    getattr(driver, method).side_effect = OSError("driver failure")
    with pytest.raises(OSError, match="driver failure"):
        pool.putconn(pool.getconn())
    getattr(driver, method).side_effect = None
    pool.putconn(pool.getconn())


def test_exposes_driver_capacity_and_closes_the_same_pool():
    driver = Mock(maxconn=3)
    pool = ProjectPool(driver, wait_timeout=1)
    assert pool.maxconn == 3
    pool.closeall()
    driver.closeall.assert_called_once_with()
