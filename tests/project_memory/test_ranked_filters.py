"""The ranked search lanes forward the recall filters to the storage searches."""

from datetime import datetime, timezone

from memos.project_dbs.item import TimeRange, TopicFilter
from memos.project_memory.store import _ranked


UTC = timezone.utc
FILTERS = [TopicFilter(create_time=TimeRange(gte=datetime(2026, 1, 1, tzinfo=UTC)))]


class FakeDB:
    def __init__(self) -> None:
        self.calls = []

    def search_topics_by_fulltext(
        self, cur, spaces, query, filters=None, top_k=20, conversation_id=None
    ):
        self.calls.append(("topic", filters, top_k))
        return []

    def search_entries_by_fulltext(
        self,
        cur,
        spaces,
        query,
        filters=None,
        top_k=None,
        per_topic=6,
        entry_types=None,
        conversation_id=None,
    ):
        self.calls.append(("entry", filters, top_k))
        return []


def params():
    return {
        "spaces": ["space-1"],
        "session": None,
        "query": "发布流程",
        "vector": None,
        "k": 10,
        "entry_candidates": 60,
        "entry_types": ["decision"],
        "filters": FILTERS,
    }


def test_topic_lane_forwards_filters():
    db = FakeDB()
    _ranked(db, None, "topic", params())
    assert db.calls == [("topic", FILTERS, 10)]


def test_entry_lane_forwards_filters():
    db = FakeDB()
    _ranked(db, None, "entry", params())
    assert db.calls == [("entry", FILTERS, 60)]
