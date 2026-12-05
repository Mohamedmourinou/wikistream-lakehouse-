"""Stream Wikimedia recent changes into Kafka.

    python -m wikistream.producer

The raw JSON is forwarded untouched (Spark keeps it in the bronze table); the key is
the wiki (e.g. "frwiki") so one wiki's events stay ordered within a partition.
On disconnect, the stream resumes from the last event seen (SSE Last-Event-ID); on a
restart, from the time of the last event already in Kafka (`since`). Either way the
outage loses nothing, and the few replayed events are deduplicated by Spark.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import time

import httpx
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from wikistream.sse import parse_sse

STREAM_URL = os.environ.get(
    "WIKI_STREAM_URL", "https://stream.wikimedia.org/v2/stream/recentchange"
)
# Wikimedia asks automated clients for a descriptive User-Agent.
USER_AGENT = os.environ.get(
    "WIKI_USER_AGENT", "wikistream-lakehouse/0.1 (open-source streaming demo; python-httpx)"
)
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TOPIC = os.environ.get("KAFKA_TOPIC", "wiki.recentchange.raw")
LOG_EVERY_S = 30

log = logging.getLogger("wikistream.producer")


def ensure_topic(bootstrap: str, topic: str, partitions: int = 3) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    futures = admin.create_topics([NewTopic(topic, num_partitions=partitions)])
    for future in futures.values():
        try:
            future.result()
        except Exception as exc:  # created concurrently by someone else
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
    log.info("created topic %s (%d partitions)", topic, partitions)


def event_time(data: str) -> str | None:
    try:
        dt = json.loads(data).get("meta", {}).get("dt")
    except (ValueError, AttributeError):
        return None
    return dt if isinstance(dt, str) else None


def last_event_time(bootstrap: str, topic: str) -> str | None:
    """Event time (meta.dt) of the most recent event already in the topic, if any."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "wikistream-resume",
            "enable.auto.commit": False,
        }
    )
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        latest: list[str] = []
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            if high <= low:
                continue
            consumer.assign([TopicPartition(topic, p, high - 1)])
            msg = consumer.poll(10)
            if msg is not None and not msg.error() and (dt := event_time(msg.value().decode())):
                latest.append(dt)
        return max(latest) if latest else None  # ISO-8601 UTC strings sort by time
    finally:
        consumer.close()


def kafka_key(data: str) -> bytes | None:
    try:
        wiki = json.loads(data).get("wiki")
    except (ValueError, AttributeError):
        return None
    return wiki.encode() if isinstance(wiki, str) else None


class Stats:
    def __init__(self) -> None:
        self.sent = self.failed = 0
        self.window_start = time.monotonic()
        self.window_sent = 0

    def delivery(self, err, _msg) -> None:
        if err is None:
            self.sent += 1
            self.window_sent += 1
        else:
            self.failed += 1
            log.warning("delivery failed: %s", err)

    def maybe_log(self) -> None:
        elapsed = time.monotonic() - self.window_start
        if elapsed >= LOG_EVERY_S:
            log.info(
                "%.1f events/s, total sent=%d failed=%d",
                self.window_sent / elapsed,
                self.sent,
                self.failed,
            )
            self.window_start, self.window_sent = time.monotonic(), 0


def run() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ensure_topic(BOOTSTRAP, TOPIC)
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "linger.ms": 200,
            "compression.type": "zstd",
            "enable.idempotence": True,
        }
    )
    stats = Stats()
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    last_event_id: str | None = None
    since = last_event_time(BOOTSTRAP, TOPIC)  # restart: catch up on the outage
    backoff = 1.0
    while not stopping:
        headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
        params = {}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        elif since:
            params["since"] = since
        try:
            timeout = httpx.Timeout(10.0, read=60.0)
            with httpx.stream(
                "GET", STREAM_URL, headers=headers, params=params, timeout=timeout
            ) as resp:
                resp.raise_for_status()
                log.info(
                    "connected (resume from %s)",
                    "last event id" if last_event_id else since or "now",
                )
                backoff = 1.0
                for event in parse_sse(resp.iter_lines()):
                    if stopping:
                        break
                    if event.event != "message" or not event.data:
                        continue
                    producer.produce(
                        TOPIC,
                        value=event.data.encode(),
                        key=kafka_key(event.data),
                        on_delivery=stats.delivery,
                    )
                    producer.poll(0)
                    if event.id:
                        last_event_id = event.id
                    stats.maybe_log()
        except (httpx.HTTPError, BufferError) as exc:
            log.warning("stream error (%s), reconnecting in %.0f s", exc, backoff)
            producer.flush(10)
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)
    log.info("flushing…")
    producer.flush(30)
    log.info("stopped: sent=%d failed=%d", stats.sent, stats.failed)


if __name__ == "__main__":
    run()
