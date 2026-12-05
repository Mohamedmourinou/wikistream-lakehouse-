"""Data quality checks on the lakehouse, run through Trino.

    uv run python -m wikistream.checks          # exit code 1 if a check fails

Bronze, silver and quarantine are written by separate streaming queries that commit
at slightly different times, so the volume checks only look at events older than a
cutoff (all queries have committed them by then).
"""

from __future__ import annotations

import os
import sys
from collections.abc import Callable
from dataclasses import dataclass

import trino

CUTOFF = "current_timestamp - INTERVAL '5' MINUTE"
T = "iceberg.wiki"


@dataclass
class Check:
    name: str
    sql: str
    passes: Callable[[tuple], bool]
    describe: Callable[[tuple], str]


CHECKS = [
    Check(
        "freshness",
        f"SELECT date_diff('second', max(event_time), current_timestamp) FROM {T}.silver_changes",
        lambda r: r[0] is not None and r[0] < 300,
        lambda r: f"latest silver event is {r[0]} s old (max 300 s)",
    ),
    Check(
        "no_loss_bronze_to_silver",
        f"""
        SELECT b.n, s.n, q.n, b.n - s.n - q.n
        FROM (SELECT count(*) n FROM {T}.bronze_events WHERE kafka_timestamp < {CUTOFF}) b,
             (SELECT count(*) n FROM {T}.silver_changes WHERE kafka_timestamp < {CUTOFF}) s,
             (SELECT count(*) n FROM {T}.quarantine WHERE kafka_timestamp < {CUTOFF}) q
        """,
        # The gap is what deduplication (and the watermark) removed: it must stay small
        # and never be negative (silver cannot hold events bronze never saw).
        lambda r: r[0] > 0 and 0 <= r[3] <= 0.01 * r[0],
        lambda r: (
            f"bronze {r[0]} = silver {r[1]} + quarantine {r[2]} + removed {r[3]}"
            f" ({100 * r[3] / max(r[0], 1):.3f} %, max 1 %)"
        ),
    ),
    Check(
        "bronze_exactly_once",
        f"""
        SELECT count(*), count(DISTINCT (kafka_partition, kafka_offset))
        FROM {T}.bronze_events
        """,
        # Bronze is not deduplicated: a Kafka offset written twice would mean a
        # micro-batch was replayed into Iceberg after a crash.
        lambda r: r[0] == r[1],
        lambda r: f"{r[0]} rows, {r[1]} distinct Kafka offsets",
    ),
    Check(
        "silver_unique_event_id",
        f"SELECT count(*), count(DISTINCT event_id) FROM {T}.silver_changes",
        lambda r: r[0] == r[1],
        lambda r: f"{r[0]} rows, {r[1]} distinct event ids",
    ),
    Check(
        "gold_reconciles_with_silver",
        f"""
        SELECT g.n, s.n
        FROM (SELECT sum(changes) n, max(window_end) last_end
              FROM {T}.gold_wiki_activity_1m) g,
             LATERAL (SELECT count(*) n FROM {T}.silver_changes
                      WHERE event_time < g.last_end
                        AND event_time >= (SELECT min(window_start)
                                           FROM {T}.gold_wiki_activity_1m)) s
        """,
        lambda r: r[0] is not None and abs(r[0] - r[1]) <= 0.001 * max(r[1], 1),
        lambda r: f"gold sum(changes) {r[0]} vs silver rows {r[1]} on closed windows",
    ),
    Check(
        "quarantine_rate",
        f"""
        SELECT q.n, b.n
        FROM (SELECT count(*) n FROM {T}.quarantine WHERE dq_error <> 'canary_event') q,
             (SELECT count(*) n FROM {T}.bronze_events) b
        """,
        lambda r: r[0] <= 0.01 * max(r[1], 1),
        lambda r: f"{r[0]} invalid events out of {r[1]} (max 1 %, canary events excluded)",
    ),
    Check(
        "source_latency_p95",
        f"""
        SELECT approx_percentile(date_diff('millisecond', event_time, kafka_timestamp), 0.5),
               approx_percentile(date_diff('millisecond', event_time, kafka_timestamp), 0.95)
        FROM {T}.silver_changes
        WHERE kafka_timestamp > current_timestamp - INTERVAL '10' MINUTE
        """,
        lambda r: r[1] is not None and r[1] < 60_000,
        lambda r: f"event -> Kafka latency p50 {r[0]} ms, p95 {r[1]} ms (last 10 min, max 60 s)",
    ),
]


def run_checks(cursor) -> list[tuple[Check, bool, str]]:
    results = []
    for check in CHECKS:
        cursor.execute(check.sql)
        row = cursor.fetchone()
        results.append((check, check.passes(row), check.describe(row)))
    return results


def main() -> None:
    conn = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="wikistream-checks",
        catalog="iceberg",
        schema="wiki",
    )
    results = run_checks(conn.cursor())
    width = max(len(c.name) for c in CHECKS)
    for check, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {check.name:<{width}}  {detail}")
    failed = sum(not ok for _, ok, _ in results)
    print(f"\n{len(results) - failed}/{len(results)} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
