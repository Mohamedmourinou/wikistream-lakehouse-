"""The streaming transformations, run on small batch DataFrames."""

from __future__ import annotations

import json
from datetime import datetime

import pytest
from pyspark.sql import Row

from wikistream import transform

T0 = datetime(2026, 12, 5, 21, 0, 0)


def event(**overrides) -> dict:
    base = {
        "meta": {
            "id": "e1",
            "dt": "2026-12-05T21:00:10.500Z",
            "domain": "fr.wikipedia.org",
            "uri": "https://fr.wikipedia.org/wiki/Paris",
        },
        "id": 1,
        "type": "edit",
        "namespace": 0,
        "title": "Paris",
        "comment": "typo",
        "timestamp": 1796504410,
        "user": "Alice",
        "bot": False,
        "minor": True,
        "length": {"old": 1000, "new": 1200},
        "revision": {"old": 10, "new": 11},
        "server_name": "fr.wikipedia.org",
        "wiki": "frwiki",
    }
    for key, value in overrides.items():
        if key == "meta":
            base["meta"] = {**base["meta"], **value}
        elif value is None:
            base.pop(key, None)
        else:
            base[key] = value
    return base


def kafka_rows(spark, payloads: list[str | dict]):
    rows = [
        Row(
            key=b"k",
            value=(p if isinstance(p, str) else json.dumps(p)).encode(),
            topic="wiki.recentchange.raw",
            partition=0,
            offset=i,
            timestamp=T0,
        )
        for i, p in enumerate(payloads)
    ]
    return spark.createDataFrame(rows)


def checked(spark, payloads):
    return transform.with_quality(transform.parse(kafka_rows(spark, payloads)))


def test_parse_types_an_edit(spark):
    row = transform.to_silver(checked(spark, [event()])).first()
    assert row.event_id == "e1"
    assert row.event_time == datetime(2026, 12, 5, 21, 0, 10, 500000)
    assert (row.wiki, row.change_type, row.user_name) == ("frwiki", "edit", "Alice")
    assert (row.is_bot, row.is_minor) == (False, True)
    assert row.bytes_delta == 200
    assert row.page_url == "https://fr.wikipedia.org/wiki/Paris"
    assert row.kafka_offset == 0


def test_new_page_delta_counts_from_zero(spark):
    payload = event(type="new", length={"new": 500}, revision={"new": 1})
    assert transform.to_silver(checked(spark, [payload])).first().bytes_delta == 500


def test_event_time_falls_back_to_unix_timestamp(spark):
    payload = event(meta={"dt": None}, timestamp=1796504410)
    row = transform.to_silver(checked(spark, [payload])).first()
    assert row.event_time == datetime(2026, 12, 5, 21, 0, 10)


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        ("{not json", "unparseable_or_missing_id"),
        (event(meta={"id": None}), "unparseable_or_missing_id"),
        (event(meta={"domain": "canary"}), "canary_event"),
        (event(meta={"dt": None}, timestamp=None), "missing_event_time"),
        (event(wiki=None), "missing_wiki"),
        (event(type="weird"), "unknown_change_type"),
        (event(bot=None), "missing_bot_flag"),
    ],
)
def test_invalid_events_go_to_quarantine_with_a_reason(spark, payload, reason):
    df = checked(spark, [payload])
    assert transform.to_silver(df).count() == 0
    rows = transform.to_quarantine(df).collect()
    assert [r.dq_error for r in rows] == [reason]
    assert rows[0].payload  # the raw payload is kept to investigate or replay


def test_log_events_without_bot_flag_are_valid(spark):
    payload = event(type="log", bot=None, length=None, revision=None, log_type="block")
    row = transform.to_silver(checked(spark, [payload])).first()
    assert row.change_type == "log" and row.bytes_delta is None


def test_bronze_keeps_the_raw_payload(spark):
    rows = transform.to_bronze(kafka_rows(spark, ["{not json", event()])).collect()
    assert [r.payload for r in rows][0] == "{not json"
    assert {r.kafka_offset for r in rows} == {0, 1}


def test_wiki_activity_per_minute(spark):
    payloads = [
        event(meta={"id": "a", "dt": "2026-12-05T21:00:05Z"}, user="Alice"),
        event(
            meta={"id": "b", "dt": "2026-12-05T21:00:40Z"},
            user="Bot1",
            bot=True,
            length={"old": 1000, "new": 900},
        ),
        event(meta={"id": "c", "dt": "2026-12-05T21:00:50Z"}, type="new", user="Alice",
              length={"new": 300}),
        event(meta={"id": "d", "dt": "2026-12-05T21:00:55Z"}, type="log", bot=None,
              length=None),
        event(meta={"id": "e", "dt": "2026-12-05T21:01:02Z"}),  # next minute
        event(meta={"id": "f", "dt": "2026-12-05T21:00:30Z"}, wiki="enwiki"),
    ]  # fmt: skip
    silver = transform.to_silver(checked(spark, payloads))
    rows = {
        (r.wiki, r.window_start.minute): r for r in transform.wiki_activity_1m(silver).collect()
    }
    fr = rows[("frwiki", 0)]
    assert (fr.changes, fr.edits, fr.new_pages, fr.bot_edits, fr.human_edits) == (4, 3, 1, 1, 2)
    assert fr.editors == 2  # Alice, Bot1
    assert (fr.bytes_added, fr.bytes_removed) == (200 + 300, 100)
    assert rows[("frwiki", 1)].changes == 1
    assert rows[("enwiki", 0)].changes == 1
