"""A single connection budget for the project database and its Add store."""

from __future__ import annotations

import os
import socket
import threading
import weakref

from contextlib import contextmanager, suppress
from contextvars import ContextVar
from time import perf_counter
from typing import TYPE_CHECKING, Any, NamedTuple

from memos.exceptions import MemOSError
from memos.project_dbs.exceptions import ProjectDBError
from memos.utils import timed_stage


if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from memos.configs.project_db import PostgresProjectDBConfig


class PoolBusyError(MemOSError, RuntimeError):
    """Preserve the existing RuntimeError contract for a pool wait timeout."""


class _Operation(NamedTuple):
    op: str
    job_stage: str | None = None


_OTHER = _Operation("other")
_operation = ContextVar("project_db_operation", default=_OTHER)
_POD = os.getenv("POD_NAME") or socket.gethostname()
_STATS_SECONDS = 10


@contextmanager
def pool_operation(op: str, job_stage: str | None = None) -> Iterator[None]:
    """Tag checkouts in this scope and any child reads using copy_context()."""
    token = _operation.set(_Operation(op, job_stage))
    try:
        yield
    finally:
        _operation.reset(token)


class _Owner(NamedTuple):
    thread: threading.Thread
    acquired_at: float
    acquire_ms: float
    operation: _Operation


def _emit(stage: str, **fields: Any) -> None:
    # Diagnostics must never change a committed transaction's outcome.
    with suppress(Exception):
        timed_stage.emit_now("project_db", stage, pod=_POD, pid=os.getpid(), **fields)


def _report(stop: threading.Event, ref: weakref.ReferenceType[ProjectPool]) -> None:
    # A reporter must not keep an otherwise unused pool alive.
    while not stop.wait(_STATS_SECONDS):
        pool = ref()
        if pool is None:
            return
        _emit("pool_status", **pool.stats())
        del pool


class ProjectPool:
    """Bound psycopg2 checkouts. Never hold the stats lock across I/O or semaphore waits."""

    def __init__(self, config: PostgresProjectDBConfig, factory: Callable[..., Any]) -> None:
        self.config = config
        self.maxconn = config.maxconn  # SourceVectors also sizes its concurrency from this.
        self.slots = threading.BoundedSemaphore(self.maxconn)
        self._owners: dict[Any, _Owner] = {}
        self._waiters = 0
        self._stats_lock = threading.Lock()
        self._stop = threading.Event()
        self.pool = factory(
            minconn=config.minconn,
            maxconn=config.maxconn,
            host=config.host,
            port=config.port,
            user=config.user,
            password=config.password,
            dbname=config.db_name,
            connect_timeout=10,
            keepalives_idle=30,
            keepalives_interval=10,
            keepalives_count=5,
        )
        self._reporter = threading.Thread(
            target=_report,
            args=(self._stop, weakref.ref(self)),
            name="project-db-stats",
            daemon=True,
        )
        try:
            self._reporter.start()
        except BaseException:
            self.pool.closeall()
            raise

    def stats(self) -> dict[str, int]:
        with self._stats_lock:
            return {"pool_in_use": len(self._owners), "pool_waiters": self._waiters}

    def _acquire_slot(self) -> bool:
        if self.slots.acquire(blocking=False):
            return True
        current = threading.current_thread()
        with self._stats_lock:
            # Independent nested transactions are valid with spare capacity. Waiting
            # while holding a connection can deadlock even when maxconn > 1.
            if any(owner.thread is current for owner in self._owners.values()):
                raise ProjectDBError("Cannot wait for a nested project DB connection")
            self._waiters += 1
        try:
            return self.slots.acquire(timeout=self.config.connection_wait_timeout or None)
        finally:
            with self._stats_lock:
                self._waiters -= 1

    def getconn(self) -> Any:
        started = perf_counter()
        operation = _operation.get()
        result = "error"
        acquired = False
        try:
            acquired = self._acquire_slot()
            if not acquired:
                result = "timeout"
                raise PoolBusyError("Project DB connection pool busy")
            if self._stop.is_set():
                raise ProjectDBError("Project DB connection pool closed")
            conn = self.pool.getconn()
            acquired_at = perf_counter()
            owner = _Owner(
                threading.current_thread(),
                acquired_at,
                round((acquired_at - started) * 1000, 3),
                operation,
            )
            with self._stats_lock:
                if self._stop.is_set():
                    raise ProjectDBError("Project DB connection pool closed")
                self._owners[conn] = owner
            return conn
        except BaseException:
            if acquired:
                self.slots.release()
            _emit(
                "connection",
                op=operation.op,
                job_stage=operation.job_stage,
                result=result,
                pool_acquire_ms=round((perf_counter() - started) * 1000, 3),
            )
            raise

    def putconn(self, conn: Any) -> None:
        released_at = perf_counter()
        with self._stats_lock:
            owner = self._owners.pop(conn, None)
        if owner is None:
            raise ProjectDBError("Connection was not borrowed from this project pool")
        result = "error"
        try:
            self.pool.putconn(conn)
            result = "success"
        finally:
            self.slots.release()
            _emit(
                "connection",
                op=owner.operation.op,
                job_stage=owner.operation.job_stage,
                result=result,
                pool_acquire_ms=owner.acquire_ms,
                connection_hold_ms=round((released_at - owner.acquired_at) * 1000, 3),
            )

    def closeall(self) -> None:
        # psycopg2 closes outstanding loans too. Wake blocked callers even if
        # connection_wait_timeout=0 and no borrower will ever return its slot.
        with self._stats_lock:
            if self._stop.is_set():
                return
            self._stop.set()
            outstanding = len(self._owners)
            self._owners.clear()
        if outstanding:
            self.slots.release(outstanding)
        self.pool.closeall()
