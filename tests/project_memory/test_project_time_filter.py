"""Project time filter parsing: create/update bounds, and/or groups and errors."""

from datetime import datetime, timezone

import pytest

from memos.project_dbs.item import TimeRange, TopicFilter
from memos.project_memory.views import parse_time_filter


UTC = timezone.utc


def when(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def test_string_value_is_an_equality_bound():
    assert parse_time_filter({"created_at": "2026-01-01"}) == TopicFilter(
        create_time=TimeRange(eq=when("2026-01-01"))
    )


def test_update_time_operators_are_kept():
    assert parse_time_filter(
        {"updated_at": {"gt": "2026-01-01", "lte": "2026-02-01"}}
    ) == TopicFilter(update_time=TimeRange(gt=when("2026-01-01"), lte=when("2026-02-01")))


def test_and_maps_to_all_of():
    assert parse_time_filter(
        {
            "and": [
                {"created_at": {"gte": "2026-01-01"}},
                {"updated_at": {"lt": "2026-02-01"}},
            ]
        }
    ) == TopicFilter(
        all_of=[
            TopicFilter(create_time=TimeRange(gte=when("2026-01-01"))),
            TopicFilter(update_time=TimeRange(lt=when("2026-02-01"))),
        ]
    )


def test_or_maps_to_any_of():
    assert parse_time_filter(
        {
            "or": [
                {"created_at": {"gte": "2026-01-01"}},
                {"updated_at": {"lte": "2026-02-01"}},
            ]
        }
    ) == TopicFilter(
        any_of=[
            TopicFilter(create_time=TimeRange(gte=when("2026-01-01"))),
            TopicFilter(update_time=TimeRange(lte=when("2026-02-01"))),
        ]
    )


def test_nested_and_inside_or_is_preserved():
    assert parse_time_filter(
        {
            "or": [
                {
                    "and": [
                        {"created_at": {"gte": "2026-01-01"}},
                        {"updated_at": {"lt": "2026-02-01"}},
                    ]
                },
                {"created_at": {"eq": "2026-03-01"}},
            ]
        }
    ) == TopicFilter(
        any_of=[
            TopicFilter(
                all_of=[
                    TopicFilter(create_time=TimeRange(gte=when("2026-01-01"))),
                    TopicFilter(update_time=TimeRange(lt=when("2026-02-01"))),
                ]
            ),
            TopicFilter(create_time=TimeRange(eq=when("2026-03-01"))),
        ]
    )


def test_naive_time_uses_the_configured_zone(monkeypatch):
    monkeypatch.setenv("PROJECT_MEMORY_NAIVE_TZ", "Asia/Shanghai")
    parsed = parse_time_filter({"created_at": "2026-01-01"})
    assert parsed.create_time.eq.utcoffset().total_seconds() == 8 * 3600


@pytest.mark.parametrize(
    "condition",
    [
        {},
        {"create_time": {"gte": "2026-01-01"}},
        {"update_time": {"gte": "2026-01-01"}},
        {"topic_name": "x"},
        {"created_at": {"between": "2026-01-01"}},
        {"created_at": []},
        {"created_at": {"gte": 123}},
        {"created_at": {"gte": "not-a-date"}},
        {"and": []},
        {"and": ["2026-01-01"]},
        {"or": "2026-01-01"},
        {"and": [{"created_at": {"gte": "2026-01-01"}}], "created_at": "2026-01-01"},
        {"or": [{"created_at": {"gte": "2026-01-01"}}], "updated_at": "2026-01-01"},
    ],
)
def test_invalid_conditions_raise_value_error(condition):
    with pytest.raises(ValueError):
        parse_time_filter(condition)
