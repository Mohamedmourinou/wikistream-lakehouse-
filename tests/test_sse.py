from wikistream.producer import kafka_key
from wikistream.sse import SseEvent, parse_sse


def test_parses_events_ids_and_ignores_comments():
    lines = [
        ":ok",
        "",
        "event: message",
        'id: [{"topic":"rc","partition":0,"offset":1}]',
        'data: {"wiki": "frwiki"}',
        "",
        "data: line1",
        "data: line2",
        "",
    ]
    assert list(parse_sse(lines)) == [
        SseEvent('{"wiki": "frwiki"}', '[{"topic":"rc","partition":0,"offset":1}]'),
        SseEvent("line1\nline2"),
    ]


def test_flushes_last_event_without_trailing_blank_line():
    assert list(parse_sse(["data: x"])) == [SseEvent("x")]


def test_kafka_key_is_the_wiki():
    assert kafka_key('{"wiki": "enwiki"}') == b"enwiki"
    assert kafka_key("not json") is None
    assert kafka_key('{"wiki": 3}') is None


def test_event_time_reads_meta_dt():
    from wikistream.producer import event_time

    assert event_time('{"meta": {"dt": "2026-12-05T21:00:00Z"}}') == "2026-12-05T21:00:00Z"
    assert event_time('{"meta": {}}') is None
    assert event_time("garbage") is None
