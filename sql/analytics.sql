-- Example queries on the lakehouse (Trino, catalog "iceberg", schema "wiki").
-- docker exec -it ws-trino trino --catalog iceberg --schema wiki

-- 1. Most active wikis over the last hour, with the share of bot edits.
SELECT wiki,
       sum(edits)                                            AS edits,
       round(100.0 * sum(bot_edits) / nullif(sum(edits), 0), 1) AS bot_pct,
       sum(new_pages)                                        AS new_pages,
       max(editors)                                          AS peak_editors_per_min
FROM gold_wiki_activity_1m
WHERE window_start > current_timestamp - INTERVAL '1' HOUR
GROUP BY wiki
ORDER BY edits DESC
LIMIT 10;

-- 2. Global activity per minute (a time series for a dashboard).
SELECT window_start, sum(changes) AS changes, sum(human_edits) AS human_edits,
       sum(bot_edits) AS bot_edits
FROM gold_wiki_activity_1m
GROUP BY window_start
ORDER BY window_start DESC
LIMIT 30;

-- 3. Largest human edits of the last hour (possible vandalism or big contributions).
SELECT event_time, wiki, title, user_name, bytes_delta, page_url
FROM silver_changes
WHERE change_type = 'edit' AND NOT is_bot
  AND event_time > current_timestamp - INTERVAL '1' HOUR
ORDER BY abs(bytes_delta) DESC
LIMIT 10;

-- 4. Bot bursts: minutes where one wiki got more than 100 bot edits.
SELECT window_start, wiki, bot_edits, new_pages
FROM gold_wiki_activity_1m
WHERE bot_edits > 100
ORDER BY bot_edits DESC
LIMIT 10;

-- 5. Iceberg time travel: the table as it was 10 minutes ago, and its commit history.
SELECT count(*) AS rows_10_min_ago
FROM silver_changes FOR TIMESTAMP AS OF current_timestamp - INTERVAL '10' MINUTE;

SELECT committed_at, operation, summary['added-records'] AS added_records
FROM "silver_changes$snapshots"
ORDER BY committed_at DESC
LIMIT 10;
