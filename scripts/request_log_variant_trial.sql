-- =====================================================================
-- TRIAL: ops.request_log.http_request as VARIANT instead of VARCHAR.
--
-- DRAFT, NOT RUN. Nothing here changes ops.request_log: it is only read.
-- The trial creates two tables, updates both, and drops both at the end.
--
-- WHY TWO COPIES. The live table's files were written by streaming ingest
-- and compaction. Comparing it with a fresh copy would measure file layout
-- as well as the column type. Both copies here are written the same way from
-- the same rows, so the column type is the only difference.
--
-- PERSONAL DATA. Both copies hold raw client addresses, and the daily scrub
-- does not know about them. Finish with step 6 on the day you start.
--
-- BEFORE YOU START
--   * The engine that runs this must have CAST(text AS VARIANT). Step 0b
--     fails on one that does not, before anything is created.
--   * Run the statements one at a time and stop at the first surprise.
--   * Nothing should be triggered on, or granted on, the trial tables.
--
-- WINDOW. 2026-12-14 to 2026-12-20 inclusive: whole days, all past the point
-- where late rows arrive, and it includes 18 December (about 274,000 rows,
-- four times a normal day).
-- =====================================================================


-- ---------------------------------------------------------------------
-- 0. Preconditions. Read-only.
-- ---------------------------------------------------------------------

-- 0a. Every value must be a JSON object. Expect not_an_object = 0.
--     If not, look at those rows before going on: step 1 would fail on
--     anything that is not JSON.
SELECT COUNT(*) AS total_rows,
       SUM(CASE WHEN http_request IS NOT JSON OBJECT THEN 1 ELSE 0 END) AS not_an_object
  FROM opteryx.ops.request_log
 WHERE event_timestamp >= CAST('2026-12-14' AS TIMESTAMP) AND event_timestamp < CAST('2026-12-21' AS TIMESTAMP);

-- 0b. The deployed engine has the cast. Expect one row: 200.
SELECT CAST('{"status": 200}' AS VARIANT) ->> 'status' AS status;


-- ---------------------------------------------------------------------
-- 1. The two copies. CREATES two tables.
--    Columns are listed in the live table's order.
-- ---------------------------------------------------------------------

CREATE TABLE opteryx.ops.request_log_trial_text AS
SELECT http_request,
       insert_id, log_name, receive_timestamp, resource, severity,
       span_id, event_timestamp, trace, trace_sampled
  FROM opteryx.ops.request_log
 WHERE event_timestamp >= CAST('2026-12-14' AS TIMESTAMP) AND event_timestamp < CAST('2026-12-21' AS TIMESTAMP);

CREATE TABLE opteryx.ops.request_log_trial_variant AS
SELECT CAST(http_request AS VARIANT) AS http_request,
       insert_id, log_name, receive_timestamp, resource, severity,
       span_id, event_timestamp, trace, trace_sampled
  FROM opteryx.ops.request_log
 WHERE event_timestamp >= CAST('2026-12-14' AS TIMESTAMP) AND event_timestamp < CAST('2026-12-21' AS TIMESTAMP);


-- ---------------------------------------------------------------------
-- 2. Same data? Read-only.
-- ---------------------------------------------------------------------

-- 2a. Same number of rows, and the same as total_rows in 0a.
SELECT 'text' AS copy, COUNT(*) AS total_rows FROM opteryx.ops.request_log_trial_text
UNION ALL
SELECT 'variant' AS copy, COUNT(*) AS total_rows FROM opteryx.ops.request_log_trial_variant;

-- 2b. Every known field, row by row. EXPECT NO ROWS.
--     Each text row counts +1 and each variant row -1, so rows that agree
--     cancel out. This works even where insert_id repeats.
SELECT insert_id, span_id, event_timestamp, status, request_method, request_url,
       remote_ip, server_ip, user_agent, referer, latency, protocol,
       request_size, response_size, SUM(side) AS surplus
  FROM (
        SELECT insert_id, span_id, event_timestamp,
               http_request->>'status' AS status,
               http_request->>'request_method' AS request_method,
               http_request->>'request_url' AS request_url,
               http_request->>'remote_ip' AS remote_ip,
               http_request->>'server_ip' AS server_ip,
               http_request->>'user_agent' AS user_agent,
               http_request->>'referer' AS referer,
               http_request->>'latency' AS latency,
               http_request->>'protocol' AS protocol,
               http_request->>'request_size' AS request_size,
               http_request->>'response_size' AS response_size,
               1 AS side
          FROM opteryx.ops.request_log_trial_text
        UNION ALL
        SELECT insert_id, span_id, event_timestamp,
               http_request->>'status' AS status,
               http_request->>'request_method' AS request_method,
               http_request->>'request_url' AS request_url,
               http_request->>'remote_ip' AS remote_ip,
               http_request->>'server_ip' AS server_ip,
               http_request->>'user_agent' AS user_agent,
               http_request->>'referer' AS referer,
               http_request->>'latency' AS latency,
               http_request->>'protocol' AS protocol,
               http_request->>'request_size' AS request_size,
               http_request->>'response_size' AS response_size,
               -1 AS side
          FROM opteryx.ops.request_log_trial_variant
       ) AS both_copies
 GROUP BY insert_id, span_id, event_timestamp, status, request_method, request_url,
          remote_ip, server_ip, user_agent, referer, latency, protocol,
          request_size, response_size
HAVING SUM(side) <> 0
 LIMIT 50;

-- 2c. Fields not listed in 2b. EXPECT different_length = 0.
--     Compares the length of the JSON with spaces removed, which does not
--     depend on key order, so a lost or extra field shows up. Rows with a \u
--     escape are left out: VARIANT stores the character itself, so their
--     length changes though the value does not. rows_compared should be close
--     to total_rows; repeated log entries can push it slightly over.
SELECT COUNT(*) AS rows_compared,
       SUM(CASE WHEN LENGTH(REPLACE(t.http_request, ' ', ''))
                  <> LENGTH(REPLACE(CAST(v.http_request AS VARCHAR), ' ', '')) THEN 1 ELSE 0 END) AS different_length
  FROM opteryx.ops.request_log_trial_text AS t
 INNER JOIN opteryx.ops.request_log_trial_variant AS v
    ON t.span_id = v.span_id AND t.insert_id = v.insert_id AND t.event_timestamp = v.event_timestamp
 WHERE POSITION('\u' IN t.http_request) = 0;


-- ---------------------------------------------------------------------
-- 3. Speed and size. Read-only.
--    Run each query three times against each table, alternating, by changing
--    _variant to _text. Ignore the first run of each. Write down the time,
--    bytes fetched and bytes billed. Also write down each table's total file
--    size from its details page.
-- ---------------------------------------------------------------------

-- 3a. A facet with few values.
SELECT http_request->>'status' AS status, COUNT(*) AS requests
  FROM opteryx.ops.request_log_trial_variant
 GROUP BY http_request->>'status'
 ORDER BY requests DESC;

-- 3b. A facet with many values.
SELECT http_request->>'user_agent' AS user_agent, COUNT(*) AS requests
  FROM opteryx.ops.request_log_trial_variant
 GROUP BY http_request->>'user_agent'
 ORDER BY requests DESC
 LIMIT 20;

-- 3c. A filter on one field while grouping by another.
SELECT http_request->>'request_method' AS request_method, COUNT(*) AS server_errors
  FROM opteryx.ops.request_log_trial_variant
 WHERE CAST(http_request->>'status' AS INT64) >= 500
 GROUP BY http_request->>'request_method'
 ORDER BY server_errors DESC;

-- 3d. Whole records, which is what Explore's detail view reads.
--     VARIANT is EXPECTED to be slower here.
SELECT *
  FROM opteryx.ops.request_log_trial_variant
 ORDER BY event_timestamp DESC
 LIMIT 200;


-- ---------------------------------------------------------------------
-- 4. The address scrub. UPDATES the trial tables only.
--    The live scrub takes rows older than 90 days. Nothing in this window is
--    that old, so the trial uses a fixed cutoff in the middle of it instead.
--    Run 4c once BEFORE 4a as well, and keep its new_scrubbed figure.
-- ---------------------------------------------------------------------

-- 4a. As it is today, on the text copy.
UPDATE opteryx.ops.request_log_trial_text
   SET http_request = REGEXP_REPLACE(http_request, '"remote_ip": ?"[^"]*"', '"remote_ip":"-"')
 WHERE event_timestamp < CAST('2026-12-17' AS TIMESTAMP)
   AND http_request RLIKE '"(remote_ip)": ?"[^"-][^"]*"';

-- 4b. The version VARIANT needs: read it as text, replace, cast it back.
UPDATE opteryx.ops.request_log_trial_variant
   SET http_request = CAST(
           REGEXP_REPLACE(CAST(http_request AS VARCHAR), '"remote_ip": ?"[^"]*"', '"remote_ip":"-"')
           AS VARIANT)
 WHERE event_timestamp < CAST('2026-12-17' AS TIMESTAMP)
   AND http_request->>'remote_ip' <> '-';

-- 4c. Expect, for both copies:
--       old_left = 0         no address left before the cutoff
--       new_scrubbed         unchanged from the run before 4a, so nothing
--                            after the cutoff was touched
--     and the same total_rows as step 2a.
SELECT 'text' AS copy, COUNT(*) AS total_rows,
       SUM(CASE WHEN event_timestamp < CAST('2026-12-17' AS TIMESTAMP) AND http_request->>'remote_ip' <> '-' THEN 1 ELSE 0 END) AS old_left,
       SUM(CASE WHEN event_timestamp >= CAST('2026-12-17' AS TIMESTAMP) AND http_request->>'remote_ip' = '-' THEN 1 ELSE 0 END) AS new_scrubbed
  FROM opteryx.ops.request_log_trial_text
UNION ALL
SELECT 'variant' AS copy, COUNT(*) AS total_rows,
       SUM(CASE WHEN event_timestamp < CAST('2026-12-17' AS TIMESTAMP) AND http_request->>'remote_ip' <> '-' THEN 1 ELSE 0 END) AS old_left,
       SUM(CASE WHEN event_timestamp >= CAST('2026-12-17' AS TIMESTAMP) AND http_request->>'remote_ip' = '-' THEN 1 ELSE 0 END) AS new_scrubbed
  FROM opteryx.ops.request_log_trial_variant;

-- 4d. Run 2b again. EXPECT NO ROWS: both scrubs changed the same thing and
--     nothing else.

-- 4e. Run 4b again. It should update no rows, so a daily run with nothing
--     to do commits nothing.


-- ---------------------------------------------------------------------
-- 5. Decide.
--    Convert the live table only if all of these hold:
--      * 2b and 4d returned no rows, 2c shows different_length = 0,
--        and 4c shows old_left = 0.
--      * the VARIANT copy is smaller.
--      * 3a to 3c are clearly faster on VARIANT.
--      * 3d is still quick enough for Explore's detail view.
-- ---------------------------------------------------------------------


-- ---------------------------------------------------------------------
-- 6. Clean up. DESTRUCTIVE: drops the two trial tables, and only those.
--    Do this whatever the result. Dropping does not prove the files are
--    gone: check that the storage for both tables is removed, because the
--    files hold raw addresses.
-- ---------------------------------------------------------------------

DROP TABLE opteryx.ops.request_log_trial_text;

DROP TABLE opteryx.ops.request_log_trial_variant;
