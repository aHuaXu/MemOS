"""Message recall honors the same project time filters as topics and entries."""

from datetime import datetime, timedelta, timezone

from memos.project_dbs.item import TimeRange, TopicFilter
from tests.project_memory.helpers import insert_message


NOW = datetime.now(timezone.utc)
RECENT = [TopicFilter(update_time=TimeRange(gte=NOW - timedelta(days=1)))]


def test_message_search_filters_by_chat_time(pg_db):
    space = pg_db.create_space("message-filter", "s")
    try:
        with pg_db._tx() as cur:
            for conversation, chat_time in (
                ("recent", NOW),
                ("old", NOW - timedelta(days=30)),
            ):
                cur.execute(
                    f"""INSERT INTO {pg_db.schema}.episodes
                        (id, space_id, conversation_key, message_seq_start, message_seq_end,
                         first_chat_time, last_chat_time)
                        VALUES (%s, %s, %s, 1, 1, %s, %s)""",
                    (f"episode-{conversation}", space.id, conversation, chat_time, chat_time),
                )
            insert_message(
                cur,
                space.project_id,
                "recent",
                "recent-message",
                1,
                "user",
                "rollback message",
                chat_time=NOW,
                schema=pg_db.schema,
            )
            insert_message(
                cur,
                space.project_id,
                "old",
                "old-message",
                1,
                "user",
                "rollback message",
                chat_time=NOW - timedelta(days=30),
                schema=pg_db.schema,
            )
        filtered = pg_db.search_message_rows_by_fulltext(
            None, [space.id], "rollback", filters=RECENT, top_k=10
        )
        assert {hit.row.message_id for hit in filtered} == {"recent-message"}
        unfiltered = pg_db.search_message_rows_by_fulltext(
            None, [space.id], "rollback", top_k=10
        )
        assert {hit.row.message_id for hit in unfiltered} == {
            "recent-message",
            "old-message",
        }
    finally:
        pg_db.delete_space(space.id)
