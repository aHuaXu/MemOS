"""Connection checkout shared by the project database and the Add store."""

import threading

from typing import Any

from memos.exceptions import MemOSError


class PoolBusyError(MemOSError, RuntimeError):
    """A project connection was not available within the configured timeout."""


class ProjectPool:
    """Wait for a slot before calling psycopg2, which raises on exhaustion."""

    def __init__(self, pool: Any, wait_timeout: int) -> None:
        self._pool = pool
        self.maxconn = pool.maxconn
        self._slots = threading.BoundedSemaphore(self.maxconn)
        self._timeout = wait_timeout or None  # Zero means wait indefinitely.

    def getconn(self) -> Any:
        if not self._slots.acquire(timeout=self._timeout):
            raise PoolBusyError("Project DB connection pool busy")
        try:
            return self._pool.getconn()
        except BaseException:
            self._slots.release()
            raise

    def putconn(self, conn: Any) -> None:
        try:
            self._pool.putconn(conn)
        finally:
            self._slots.release()

    def closeall(self) -> None:
        self._pool.closeall()
