"""Project retrieval passes time filters through to the storage recall."""

import asyncio

from datetime import datetime, timezone

from memos.project_dbs.item import TimeRange, TopicFilter
from memos.project_memory.retrieval import ProjectRetrieval
from memos.project_memory.store import Scope


UTC = timezone.utc


class FakeStore:
    def __init__(self) -> None:
        self.recall_filters = []
        self.message_filters = []

    def validate(self, scope):
        return scope

    def recall(self, scope, query, vector, session, limit, threshold=0.45, *, filters=None):
        self.recall_filters.append(filters)
        return [], False

    def search_messages(self, scope, query, vector, limit, threshold, filters=None):
        self.message_filters.append(filters)
        return []


def search(store, *, filters):
    service = ProjectRetrieval(store)
    try:
        asyncio.run(
            service.search(
                Scope(None, ("space-1",)),
                "发布流程",
                None,
                ["project"],
                5,
                filters=filters,
            )
        )
    finally:
        service.close()


def test_filters_reach_the_storage_recall():
    store = FakeStore()
    filters = [TopicFilter(create_time=TimeRange(gte=datetime(2026, 1, 1, tzinfo=UTC)))]
    search(store, filters=filters)
    assert store.recall_filters == [filters]
    assert store.message_filters == [filters]


def test_no_filters_reaches_recall_as_none():
    store = FakeStore()
    search(store, filters=None)
    assert store.recall_filters == [None]
    assert store.message_filters == [None]
