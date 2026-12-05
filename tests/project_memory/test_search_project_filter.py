"""Search project filter: global and project-group shapes reach the retrieval service."""

import asyncio

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from memos.api.handlers.project_retrieval import ProjectReadError, search_project
from memos.api.product_models import APISearchRequest
from memos.project_dbs.item import TimeRange, TopicFilter


UTC = timezone.utc


def when(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


class FakeService:
    def __init__(self) -> None:
        self.filters = []

    async def search(
        self,
        scope,
        query,
        session,
        views,
        limit,
        personal,
        *,
        threshold=0.45,
        filters=None,
    ):
        self.filters.append(filters)
        return {"topics": []}


def run(
    search_filter,
    *,
    views=("project",),
    user_id="member",
    readable_cube_ids=None,
    service=None,
):
    service = service or FakeService()
    request = SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(project_retrieval=service),
        )
    )
    body = APISearchRequest(
        query="发布流程",
        user_id=user_id,
        include_memory_view=list(views),
        space_ids=["space-1"],
        readable_cube_ids=readable_cube_ids,
        filter=search_filter,
    )
    result = asyncio.run(search_project(request, body, lambda _req: None))
    assert result["code"] == 200
    return service.filters[-1]


def test_global_filter_is_parsed_as_project_time():
    assert run({"and": [{"created_at": {"gte": "2026-01-01"}}]}) == [
        TopicFilter(all_of=[TopicFilter(create_time=TimeRange(gte=when("2026-01-01")))])
    ]


def test_flat_time_filter_is_parsed():
    assert run({"updated_at": {"lt": "2026-02-01"}}) == [
        TopicFilter(update_time=TimeRange(lt=when("2026-02-01")))
    ]


def test_nested_and_or_is_parsed():
    assert run(
        {
            "and": [
                {"created_at": {"gte": "2025-11-01"}},
                {
                    "or": [
                        {"updated_at": {"gte": "2025-11-03"}},
                        {"updated_at": {"lte": "2025-11-04"}},
                    ]
                },
            ]
        }
    ) == [
        TopicFilter(
            all_of=[
                TopicFilter(create_time=TimeRange(gte=when("2025-11-01"))),
                TopicFilter(
                    any_of=[
                        TopicFilter(update_time=TimeRange(gte=when("2025-11-03"))),
                        TopicFilter(update_time=TimeRange(lte=when("2025-11-04"))),
                    ]
                ),
            ]
        )
    ]


def test_project_group_is_parsed_and_other_groups_are_ignored():
    filters = run(
        {
            "cube-user": {"agent_id": "agent-1"},
            "project": {"and": [{"created_at": {"gte": "2026-01-01"}}]},
        },
        readable_cube_ids=["cube-user"],
    )
    assert filters == [
        TopicFilter(all_of=[TopicFilter(create_time=TimeRange(gte=when("2026-01-01")))])
    ]


def test_mixed_view_cube_filter_without_a_project_group_means_no_project_filter():
    assert (
        run(
            {"cube-user": {"agent_id": "agent-1"}},
            views=("project", "detail_factual"),
            readable_cube_ids=["cube-user"],
        )
        is None
    )


def test_mixed_view_cube_filter_falls_back_to_the_request_user_id():
    assert (
        run(
            {"alice": {"agent_id": "agent-1"}},
            views=("project", "detail_factual"),
            user_id="alice",
            readable_cube_ids=None,
        )
        is None
    )


def test_mixed_view_unified_personal_filter_does_not_fail_the_request():
    assert (
        run(
            {"and": [{"agent_id": "agent-1"}]},
            views=("project", "detail_factual"),
            readable_cube_ids=["cube-user"],
        )
        is None
    )


def test_project_only_filter_keyed_by_a_space_is_invalid():
    with pytest.raises(ProjectReadError) as caught:
        run(
            {"space-1": {"created_at": {"gte": "2026-01-01"}}},
            readable_cube_ids=["space-1"],
        )
    assert caught.value.status_code == 400
    assert caught.value.reason == "INVALID_FILTER"


@pytest.mark.parametrize("empty", [None, {}])
def test_empty_filter_means_no_project_filter(empty):
    assert run(empty) is None


@pytest.mark.parametrize(
    "search_filter",
    [
        {"topic_name": "发布流程"},
        {"project": {"topic_name": "发布流程"}},
        {"project": {"created_at": {"between": "2026-01-01"}}},
        {"project": {}},
        {"project": "2026-01-01"},
    ],
)
def test_non_time_project_conditions_are_invalid(search_filter):
    with pytest.raises(ProjectReadError) as caught:
        run(search_filter)
    assert caught.value.status_code == 400
    assert caught.value.reason == "INVALID_FILTER"
